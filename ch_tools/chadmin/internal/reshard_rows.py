"""Copy a quiescent local table into an exclusively owned, empty Distributed target."""

import hashlib
import json
import os
import posixpath
import re
from collections import Counter, defaultdict
from dataclasses import dataclass
from itertools import accumulate
from pathlib import Path
from typing import Optional

from click import Context, echo
from tenacity import Retrying, retry_if_exception_type, stop_after_delay, wait_fixed

from ch_tools.chadmin.internal.object_storage.part_recovery_source import (
    TableRef,
    parse_qualified_table,
    quote_identifier,
    quote_string,
)
from ch_tools.chadmin.internal.utils import execute_query, replace_macros
from ch_tools.common.clickhouse.config import get_clickhouse_config

# Put settings in SQL so they also apply when chadmin uses clickhouse-client.
READ_SETTINGS = (
    "max_parallel_replicas=1, use_query_cache=0, final=0, limit=0, offset=0, skip_unavailable_shards=0, "
    "read_overflow_mode='throw', read_overflow_mode_leaf='throw', result_overflow_mode='throw', "
    "timeout_overflow_mode='throw', timeout_overflow_mode_leaf='throw', transfer_overflow_mode='throw', "
    "group_by_overflow_mode='throw', sort_overflow_mode='throw', distinct_overflow_mode='throw', "
    "set_overflow_mode='throw', join_overflow_mode='throw'"
)
# A missing unselected source replica is harmless. Validate the selected endpoints
# in the source census, and keep strict delivery settings on the outer INSERT.
AVAILABLE_SETTINGS = READ_SETTINGS.replace(
    "skip_unavailable_shards=0", "skip_unavailable_shards=1"
)
WRITE_SETTINGS = (
    READ_SETTINGS + ", distributed_foreground_insert=1, async_insert=0, "
    "parallel_distributed_insert_select=0, insert_shard_id=0, "
    "insert_distributed_one_random_shard=0"
)


def _rows(ctx: Context, sql: str, settings: str = READ_SETTINGS) -> list[dict]:
    return execute_query(ctx, f"{sql} SETTINGS {settings}", format_="JSON")["data"]


def _predicate(table: TableRef, column: str = "table") -> str:
    return f"database={quote_string(table.database)} AND {column}={quote_string(table.table)}"


def _engine_arguments(engine: str) -> list[str]:
    """Split ClickHouse's canonical engine_full at outer commas, before SETTINGS."""
    prefix = "Distributed("
    if not engine.startswith(prefix):
        raise ValueError("--target-distributed must be a Distributed table")
    start = len(prefix)
    depth = 0
    args = []
    tokens = (
        r"""'(?:\\.|''|[^'\\])*'|"(?:\\.|""|[^"\\])*"|`(?:\\.|``|[^`\\])*`|[\[\](),]"""
    )
    for match in re.finditer(tokens, engine[start:]):
        token = match[0]
        if token in ("(", "["):
            depth += 1
        elif token in (")", "]") and depth:
            depth -= 1
        elif depth == 0 and token in (",", ")"):
            end = len(prefix) + match.start()
            args.append(engine[start:end].strip())
            if token == ")":
                return args
            start = end + 1
    raise ValueError(f"Cannot resolve Distributed engine arguments: {engine}")


@dataclass
class Destination:
    cluster: str
    local: TableRef
    key: Optional[str]


def _distributed_args(ctx: Context, engine: str) -> tuple[dict, Optional[str]]:
    args = _engine_arguments(engine)
    if not 3 <= len(args) <= 5 or any(
        not re.fullmatch(r"'(?:\\.|''|[^'\\])*'", arg) for arg in args[:3]
    ):
        raise ValueError(
            "Expected a Distributed engine with a named cluster, database and table"
        )
    names = _rows(
        ctx, f"SELECT {args[0]} AS cluster, {args[1]} AS db, {args[2]} AS tbl"
    )[0]
    return names, args[3] if len(args) >= 4 else None


def _destination(ctx: Context, table: TableRef) -> Destination:
    metadata = _rows(
        ctx, f"SELECT engine_full FROM system.tables WHERE {_predicate(table, 'name')}"
    )
    if not metadata:
        raise ValueError(f"Distributed table {table.display} does not exist")
    names, key = _distributed_args(ctx, metadata[0]["engine_full"])
    cluster = names["cluster"]
    if "{" in cluster:
        macros = _rows(ctx, "SELECT macro, substitution FROM system.macros")
        cluster = replace_macros(
            cluster, {r["macro"]: r["substitution"] for r in macros}
        )
    if not names["db"]:
        raise ValueError(
            "The Distributed target must specify its local database explicitly"
        )
    return Destination(
        cluster,
        TableRef(names["db"], names["tbl"]),
        key,
    )


@dataclass
class Replica:
    shard: int
    address: str
    weight: int
    # clusterAllReplicas numbers endpoints in (shard_num, replica_num) order.
    index: int
    internal_replication: bool


def _topology(ctx: Context, cluster: str) -> list[Replica]:
    data = _rows(
        ctx,
        f"""
        SELECT shard_num, shard_weight, host_name, port, internal_replication FROM system.clusters
        WHERE cluster={quote_string(cluster)} ORDER BY shard_num, replica_num
    """,
    )
    replicas = [
        Replica(
            r["shard_num"],
            f"{r['host_name']}:{r['port']}",
            r["shard_weight"],
            i,
            r["internal_replication"],
        )
        for i, r in enumerate(data, 1)
    ]
    if not replicas or len({r.address for r in replicas}) != len(replicas):
        raise ValueError(f"Cluster {cluster} is empty or reuses a replica endpoint")
    return replicas


def _all(cluster: str, expression: str) -> str:
    return f"clusterAllReplicas({quote_string(cluster)}, {expression})"


def _catalog(cluster: Optional[str], table: str) -> str:
    return _all(cluster, table) if cluster else table


def _check_visibility(
    ctx: Context, table: TableRef, cluster: Optional[str], settings: str
) -> None:
    # Query the remote catalogs directly: ClickHouse can evaluate an uncorrelated
    # scalar subquery inside a cluster view on the initiator.
    policies = _catalog(cluster, "system.row_policies")
    protected = _rows(
        ctx,
        f"""SELECT count() AS n FROM {policies}
        WHERE (database IN ('', {quote_string(table.database)}) AND table IN ('', {quote_string(table.table)}))
           OR (database IN ('', 'system') AND table IN ('', 'one', 'tables', 'columns', 'clusters', 'replicas',
               'settings', 'row_policies', 'processes', 'parts', 'asynchronous_inserts', 'distribution_queue', 'zookeeper', 'macros'))""",
        settings,
    )
    filters = _catalog(cluster, "system.settings")
    filtered = _rows(
        ctx,
        f"""SELECT count() AS n FROM {filters}
        WHERE (name='additional_result_filter' AND value!='') OR
              (name='additional_table_filters' AND value!='{{}}')""",
        settings,
    )
    if any(len(result) != 1 or int(result[0]["n"]) for result in (protected, filtered)):
        raise ValueError(
            f"Cannot verify unfiltered rows of {cluster or 'coordinator'}/{table.display}: row policy or query filter"
        )


def _local_tables(
    ctx: Context, cluster: str, table: TableRef, settings: str
) -> dict[int, dict]:
    # Evaluate server identity and Keeper status on the node owning the local table.
    _check_visibility(ctx, table, cluster, settings)
    view = f"""view(SELECT serverUUID() AS server_id, t.engine AS engine,
        hasToken(normalizeQueryKeepNames(t.create_table_query), 'TTL') AS has_ttl,
        r.zookeeper_name AS keeper, r.zookeeper_path AS path,
        NOT r.is_readonly AND NOT r.is_session_expired AND r.queue_size=0
            AND r.zookeeper_exception='' AS idle,
        r.log_pointer > r.log_max_index AS caught_up, r.log_max_index=0 AS first_entry
        FROM system.one LEFT JOIN
            (SELECT toUInt8(0) AS dummy, database, name, engine, create_table_query FROM system.tables
             WHERE {_predicate(table, 'name')}) AS t USING (dummy)
        LEFT JOIN
            (SELECT * FROM system.replicas WHERE {_predicate(table)}) AS r
        ON t.database=r.database AND t.name=r.table)"""
    rows = _rows(ctx, f"SELECT _shard_num AS i, * FROM {_all(cluster, view)}", settings)
    for row in rows:
        if not row["engine"]:
            raise ValueError(
                f"Missing local table {table.display} on responding endpoint {row['i']} of {cluster}"
            )
    return {r["i"]: r for r in rows}


def _check_shards(replicas: list[Replica], metadata: dict[int, dict]) -> None:
    owners: dict[tuple[str, str], int] = {}
    for replica in replicas:
        row = metadata.get(replica.index)
        if not row:
            continue
        identities = [("server", row["server_id"])]
        if row["path"]:
            identities.append(("Keeper path", posixpath.normpath(row["path"])))
        for identity in identities:
            other = owners.setdefault(identity, replica.shard)
            if other != replica.shard:
                raise ValueError(
                    f"Cannot prove disjoint shards {other} and {replica.shard}: repeated {identity[0]} {identity[1]}"
                )


def _keeper_children(
    ctx: Context, cluster: str, index: int, state: dict, name: str, settings: str
) -> list[dict]:
    condition = f"path={quote_string(state['path'])} AND name={quote_string(name)}"
    if state["keeper"] != "default":
        columns = _all(cluster, "system.columns")
        available = _rows(
            ctx,
            f"SELECT _shard_num AS i FROM {columns} WHERE database='system' AND table='zookeeper' AND name='zookeeperName'",
            settings,
        )
        if not any(row["i"] == index for row in available):
            raise ValueError(
                f"Cannot verify auxiliary Keeper {state['keeper']}: system.zookeeper lacks zookeeperName"
            )
        condition += f" AND zookeeperName={quote_string(state['keeper'])}"
    return _rows(
        ctx,
        f"SELECT _shard_num AS i, value, numChildren FROM {_all(cluster, 'system.zookeeper')} WHERE {condition}",
        settings,
    )


def _empty_keeper_log(
    ctx: Context, cluster: str, index: int, state: dict, settings: str
) -> bool:
    # log_max_index=0 denotes both an empty log and its first entry.
    children = _keeper_children(ctx, cluster, index, state, "log", settings)
    return any(row["i"] == index and row["numChildren"] == 0 for row in children)


def _check_replica_groups(
    ctx: Context,
    cluster: str,
    replicas: list[Replica],
    metadata: dict[int, dict],
    side: str,
    settings: str,
) -> None:
    by_shard: dict[int, list[int]] = defaultdict(list)
    for replica in replicas:
        if replica.index in metadata:
            by_shard[replica.shard].append(replica.index)
    for shard, indexes in by_shard.items():
        if len(indexes) < 2:
            continue
        paths = {(metadata[i]["keeper"], metadata[i]["path"]) for i in indexes}
        if len(paths) != 1 or not metadata[indexes[0]]["path"]:
            raise ValueError(
                f"Cannot identify one replicated {side} table within shard {shard}"
            )
        children = _keeper_children(
            ctx,
            cluster,
            indexes[0],
            metadata[indexes[0]],
            "table_shared_id",
            settings,
        )
        shared = {r["i"]: r["value"] for r in children}
        ids = {shared.get(i) for i in indexes}
        if len(ids) != 1 or not all(ids):
            raise ValueError(
                f"Cannot verify a shared Keeper table identity within {side} shard {shard}"
            )


def _current_sources(
    ctx: Context, cluster: str, replicas: list[Replica], metadata: dict[int, dict]
) -> list[Replica]:
    # The log pointer is the NEXT entry to fetch. An empty local queue alone
    # cannot prove that a replica has seen the latest entry for the fixed history.
    _check_shards(replicas, metadata)
    _check_replica_groups(
        ctx, cluster, replicas, metadata, "source", AVAILABLE_SETTINGS
    )
    states = {i: row for i, row in metadata.items() if row["path"] and row["idle"]}
    current = {i for i, row in states.items() if row["caught_up"]}
    shard_sizes = Counter(r.shard for r in replicas)
    selected: dict[int, Replica] = {}
    for replica in replicas:
        engine = metadata.get(replica.index, {}).get("engine", "")
        if replica.index in current or (
            shard_sizes[replica.shard] == 1
            and engine.endswith("MergeTree")
            and not engine.startswith("Replicated")
        ):
            selected.setdefault(replica.shard, replica)
    for index, row in states.items():
        replica = replicas[index - 1]
        if (
            replica.shard not in selected
            and row["first_entry"]
            and _empty_keeper_log(ctx, cluster, index, row, AVAILABLE_SETTINGS)
        ):
            selected[replica.shard] = replica
    missing = shard_sizes.keys() - selected.keys()
    if missing:
        raise ValueError(
            f"No current local MergeTree replica for source shards {sorted(missing)} of {cluster}"
        )
    return sorted(selected.values(), key=lambda r: r.shard)


def _schemas(
    ctx: Context, cluster: Optional[str], table: TableRef, settings: str = READ_SETTINGS
) -> dict[int, dict[str, str]]:
    catalog = _catalog(cluster, "system.columns")
    index = "_shard_num" if cluster else "0"
    columns = _rows(
        ctx,
        f"""
        SELECT {index} AS i, name, type, default_kind = 'MATERIALIZED' AS generated FROM {catalog}
        WHERE {_predicate(table)} AND (default_kind NOT IN ('ALIAS', 'EPHEMERAL') OR name='_shard_num')
        ORDER BY position
    """,
        settings,
    )
    result: dict[int, dict[str, str]] = defaultdict(dict)
    for row in columns:
        if row["generated"]:
            raise ValueError(
                f"Cannot preserve MATERIALIZED column {table.display}.{row['name']} through Distributed insertion"
            )
        result[row["i"]][row["name"]] = row["type"]
    return result


# Only forecast expressions whose result depends exclusively on the copied columns.
_FORECAST_FUNCTIONS = {
    "intHash32",
    "intHash64",
    "cityHash64",
    "sipHash64",
    "farmFingerprint64",
    "xxHash32",
    "xxHash64",
    "tuple",
    "toInt8",
    "toInt16",
    "toInt32",
    "toInt64",
    "toUInt8",
    "toUInt16",
    "toUInt32",
    "toUInt64",
    "modulo",
    "intDiv",
    "plus",
    "minus",
    "multiply",
}


def _forecast(
    ctx: Context,
    key: Optional[str],
    source: str,
    weights: dict[int, int],
    columns: list[str],
    row_count: int,
) -> None:
    if len(weights) == 1:
        echo(f"Forecast: shard {next(iter(weights))} = {row_count} rows")
        return
    if key is None:
        raise ValueError("A multi-shard Distributed target requires a sharding key")
    words = re.findall(r"([a-zA-Z_]\w*)\s*(\()?", key)
    if not re.fullmatch(r"[\w\s()+*,%\-]+", key, re.ASCII) or any(
        w not in (_FORECAST_FUNCTIONS if call else columns) for w, call in words
    ):
        echo(
            f"Forecast unavailable: key {key} is random or its determinism cannot be established"
        )
        return
    result_type = execute_query(
        ctx,
        f"SELECT ({key}) FROM {source} LIMIT 0 SETTINGS {READ_SETTINGS}",
        format_="JSON",
    )["meta"][0]["type"]
    match = re.fullmatch(
        r"(?:LowCardinality\()?((?:U?Int)(?:8|16|32|64))\)?", result_type
    )
    if not match:
        echo(
            f"Forecast unavailable: cannot reproduce native routing for key type {result_type}"
        )
        return
    cast = "toUInt32" if match[1] in ("Int8", "Int16", "Int32") else "toUInt64"
    total_weight = sum(weights.values())
    bounds = list(accumulate(weights.values()))
    projection = ", ".join(
        f"countIf(slot >= {end - weight} AND slot < {end}) AS shard_{shard}"
        for (shard, weight), end in zip(weights.items(), bounds)
    )
    slot = f"modulo({cast}(routing_key), toUInt64({total_weight}))"
    alternate = ""
    if match[1] in ("Int8", "Int16"):
        # Distributed casts signed negatives at their native width for constant
        # columns and at UInt32 width for vectors. Only publish an unambiguous plan.
        narrow = f"toU{match[1]}(routing_key)"
        alternate = f", modulo({narrow}, toUInt64({total_weight})) AS narrow_slot"
        projection += ", countIf(slot != narrow_slot) AS ambiguous"
    data = _rows(
        ctx,
        f"SELECT {projection} FROM (SELECT {slot} AS slot {alternate} "
        f"FROM (SELECT ({key}) AS routing_key FROM {source}))",
    )[0]
    if int(data.pop("ambiguous", 0)):
        echo(
            f"Forecast unavailable: negative {match[1]} keys may route differently in constant and vector blocks"
        )
        return
    if sum(map(int, data.values())) != row_count:
        raise RuntimeError(
            "Source row count changed or a selected replica became unavailable during the forecast"
        )
    for shard in weights:
        echo(f"Forecast: shard {shard} = {data[f'shard_{shard}']} rows")


COUNT_ONLY = "count() AS n, toUInt64(0) AS checksum"


def _replica_stats(
    ctx: Context,
    cluster: str,
    table: TableRef,
    replicas: list[Replica],
    aggregate: str,
    settings: str,
) -> dict[int, tuple[int, int]]:
    indexes = ", ".join(str(r.index) for r in replicas)
    view = f"view(SELECT {aggregate} FROM {table.sql} AS data WHERE shardNum() IN ({indexes}))"
    rows = _rows(
        ctx,
        f"SELECT _shard_num AS i, n, checksum FROM {_all(cluster, view)} WHERE _shard_num IN ({indexes})",
        settings,
    )
    return {r["i"]: (int(r["n"]), int(r["checksum"])) for r in rows}


class ReplicaDataMismatch(RuntimeError):
    """Foreground delivery may finish before a receiving replica fetches its parts."""


def _target_state(
    ctx: Context, target: Destination, replicas: list[Replica], aggregate: str
) -> dict[int, tuple[int, int]]:
    stats = _replica_stats(
        ctx, target.cluster, target.local, replicas, aggregate, READ_SETTINGS
    )
    by_shard: dict[int, tuple[int, int]] = {}
    for replica in replicas:
        if replica.index not in stats:
            raise RuntimeError(f"Missing target replica {replica.address}")
        state = stats[replica.index]
        if by_shard.setdefault(replica.shard, state) != state:
            raise ReplicaDataMismatch(
                f"Target replicas on shard {replica.shard} have different row counts or checksums"
            )
    return by_shard


def _report_target(
    ctx: Context,
    target: Destination,
    replicas: list[Replica],
    metadata: dict[int, dict],
) -> None:
    try:
        stats = _replica_stats(
            ctx, target.cluster, target.local, replicas, COUNT_ONLY, AVAILABLE_SETTINGS
        )
    except Exception:
        # Some remote errors abort the entire distributed SELECT.
        stats = {}
    for replica in replicas:
        if replica.index in stats:
            detail = f"{stats[replica.index][0]} rows"
        else:
            try:
                # Route the matching catalog row to this endpoint's zero-based slot.
                # Forced pruning keeps errors on other replicas out of this query.
                slot = f"if(name={quote_string(target.local.table)}, {replica.index - 1}, {replica.index})"
                catalog = _all(target.cluster, f"system.tables, {slot}")
                query = f"""SELECT _shard_num AS i, serverUUID() AS server_id, total_rows AS n
                    FROM {catalog} WHERE {_predicate(target.local, 'name')}
                    SETTINGS {READ_SETTINGS}, optimize_skip_unused_shards=1, force_optimize_skip_unused_shards=2"""
                row = execute_query(ctx, query, format_="JSON", retry_max_attempts=1)[
                    "data"
                ][0]
                if row["n"] is None:
                    raise ValueError("No exact catalog row count")
                detail = (
                    f"{row['n']} rows"
                    if row["i"] == replica.index
                    and row["server_id"] == metadata[replica.index]["server_id"]
                    else "server identity mismatch"
                )
            except Exception:
                detail = "unavailable"
        echo(f"Target shard {replica.shard} ({replica.address}): {detail}", err=True)


def _check_queues(
    ctx: Context,
    source_cluster: str,
    distributed: TableRef,
    target: Destination,
    active_tag: Optional[str] = None,
) -> None:
    participants = {
        None: READ_SETTINGS,
        source_cluster: AVAILABLE_SETTINGS,
        target.cluster: READ_SETTINGS,
    }
    for cluster, settings in participants.items():
        if active_tag:
            active = _rows(
                ctx,
                f"SELECT count() AS n FROM {_catalog(cluster, 'system.processes')} "
                f"WHERE Settings['log_comment']={quote_string(active_tag)}",
                settings,
            )
            if int(active[0]["n"]):
                raise RuntimeError(
                    f"Previous reshard query is still active ({active_tag})"
                )
        index = "_shard_num" if cluster else "0"
        pending: set[tuple[int, str, str]] = set()
        for catalog, condition in (
            ("system.distribution_queue", "data_files>0 OR broken_data_files>0"),
            ("system.asynchronous_inserts", "total_bytes>0"),
        ):
            rows = _rows(
                ctx,
                f"SELECT {index} AS i, database, table FROM {_catalog(cluster, catalog)} WHERE {condition}",
                settings,
            )
            pending.update((r["i"], r["database"], r["table"]) for r in rows)
        if not pending:
            continue
        if any(
            TableRef(db, name) in (distributed, target.local) for _, db, name in pending
        ):
            raise RuntimeError(
                f"Pending Distributed files or asynchronous inserts for the target on {cluster or 'coordinator'}"
            )
        names = ", ".join(
            f"({quote_string(db)}, {quote_string(name)})" for _, db, name in pending
        )
        tables = _rows(
            ctx,
            f"SELECT {index} AS i, database, name, engine_full FROM {_catalog(cluster, 'system.tables')} WHERE (database, name) IN ({names})",
            settings,
        )
        for row in tables:
            identity = (row["i"], row["database"], row["name"])
            if identity not in pending:
                continue
            pending.remove(identity)
            if row["engine_full"].startswith("Distributed("):
                remote, _ = _distributed_args(ctx, row["engine_full"])
                if (
                    remote["db"] in ("", target.local.database)
                    and remote["tbl"] == target.local.table
                ):
                    raise RuntimeError(
                        f"Pending inserts via {row['database']}.{row['name']} may reach {target.local.display}"
                    )
        if pending:
            raise RuntimeError("Could not identify all tables with pending inserts")


def _require_empty(ctx: Context, target: Destination, replicas: list[Replica]) -> None:
    # New MergeTree targets must also be physically empty. A row policy or a
    # lightweight delete can hide stored rows from an ordinary SELECT count().
    view = f"view(SELECT sum(rows) AS n FROM system.parts WHERE active AND {_predicate(target.local)})"
    observed = _rows(
        ctx, f"SELECT _shard_num AS i, n FROM {_all(target.cluster, view)}"
    )
    rows = {r["i"]: int(r["n"]) for r in observed}
    if rows.keys() != {r.index for r in replicas}:
        raise RuntimeError("Could not check every target replica")
    nonempty = [r.address for r in replicas if rows[r.index]]
    if nonempty:
        raise RuntimeError(f"Target is not empty on {', '.join(nonempty)}")


def _check_target_replication(
    ctx: Context, target: Destination, metadata: dict[int, dict]
) -> None:
    replicated = {
        i for i, row in metadata.items() if row["engine"].startswith("Replicated")
    }
    if not replicated:
        return
    states = _local_tables(ctx, target.cluster, target.local, READ_SETTINGS)
    for index in replicated:
        row = states.get(index)
        if (
            not row
            or not row["path"]
            or not row["idle"]
            or not (
                row["caught_up"]
                or row["first_entry"]
                and _empty_keeper_log(ctx, target.cluster, index, row, READ_SETTINGS)
            )
        ):
            raise RuntimeError(
                f"Cannot confirm an empty, caught-up replication queue on target replica {index}"
            )


def _check_receivers(
    ctx: Context,
    source: TableRef,
    source_tables: dict[int, dict],
    target: Destination,
    targets: list[Replica],
) -> dict[int, dict]:
    target_tables = _local_tables(ctx, target.cluster, target.local, READ_SETTINGS)
    if {r.index for r in targets} != target_tables.keys() or any(
        r["engine"] not in ("MergeTree", "ReplicatedMergeTree") or r["has_ttl"]
        for r in target_tables.values()
    ):
        raise ValueError(
            "Expected a MergeTree or ReplicatedMergeTree target without TTL on every receiving replica"
        )
    _check_shards(targets, target_tables)
    direct = [
        target_tables[r.index]["server_id"]
        for r in targets
        if not r.internal_replication
    ]
    if len(set(direct)) != len(direct):
        raise ValueError(
            "Multiple target endpoints deliver to the same server with internal_replication disabled"
        )
    _check_replica_groups(
        ctx,
        target.cluster,
        [r for r in targets if r.internal_replication],
        target_tables,
        "target",
        READ_SETTINGS,
    )
    same_nodes = {r["server_id"] for r in source_tables.values()} & {
        r["server_id"] for r in target_tables.values()
    }
    if source == target.local and same_nodes:
        raise ValueError(
            "Source and destination are the same table on a participating server"
        )
    # Different Keeper connection names can point to the same ensemble.
    source_paths = {
        posixpath.normpath(r["path"]) for r in source_tables.values() if r["path"]
    }
    if any(
        r["path"] and posixpath.normpath(r["path"]) in source_paths
        for r in target_tables.values()
    ):
        raise ValueError(
            "Cannot prove independent source and target: matching Keeper replication paths, regardless of Keeper alias"
        )
    return target_tables


def _copy_columns(
    ctx: Context,
    cluster: str,
    source: TableRef,
    sources: list[Replica],
    target: Destination,
    distributed: TableRef,
    targets: list[Replica],
) -> tuple[list[str], str]:
    source_schemas = _schemas(ctx, cluster, source, AVAILABLE_SETTINGS)
    target_schemas = _schemas(ctx, target.cluster, target.local)
    columns = source_schemas.get(sources[0].index)
    if (
        not columns
        or any(source_schemas.get(r.index) != columns for r in sources)
        or any(target_schemas.get(r.index) != columns for r in targets)
    ):
        raise ValueError(
            "Source and local target stored columns must have matching names, types and insertability"
        )
    if "_shard_num" in columns:
        raise ValueError(
            "Column _shard_num conflicts with the Distributed replica selector"
        )
    if _schemas(ctx, None, distributed).get(0) != columns:
        raise ValueError(
            "Distributed and source insertable columns must have matching names and types"
        )
    stored = ", ".join(f"data.{quote_identifier(name)}" for name in columns)
    return (
        list(columns),
        f"count() AS n, sum(cityHash64(tuple({stored}))) AS checksum",
    )


def _claim_target(
    ctx: Context,
    target: Destination,
    replicas: list[Replica],
) -> Path:
    # Different Distributed routes can overlap on the same local table.
    identity = [target.local.database, target.local.table]
    tag = (
        "chadmin-reshard-rows-"
        + hashlib.sha256(json.dumps(identity).encode()).hexdigest()
    )
    marker = Path(get_clickhouse_config(ctx).data_path, "flags", tag)
    marker.parent.mkdir(parents=True, exist_ok=True)
    for previous in marker.parent.glob("chadmin-reshard-[0-9a-f]*"):
        try:
            contents = previous.read_bytes()
        except FileNotFoundError:
            continue
        if contents.endswith(b"\n") and not contents.endswith(
            f"/{target.local.display}\n".encode()
        ):
            continue
        raise RuntimeError(
            f"Reconcile the earlier receiver-specific reshard marker {previous} before starting a load"
        )
    try:
        with marker.open("x", encoding="utf-8") as handle:
            handle.write(f"{target.cluster}/{target.local.display}\n")
            handle.flush()
            os.fsync(handle.fileno())
    except FileExistsError:
        echo(f"Active or unconfirmed reshard marker: {marker}", err=True)
        _require_empty(ctx, target, replicas)
        raise RuntimeError(
            f"An earlier delivery is unconfirmed. Verify tagged queries, queues and all receivers before clearing {marker}"
        )
    directory = os.open(marker.parent, os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)
    return marker


def _verify_delivery(
    ctx: Context,
    target: Destination,
    replicas: list[Replica],
    aggregate: str,
    expected: tuple[int, int],
) -> dict[int, int]:
    verify = Retrying(
        retry=retry_if_exception_type(ReplicaDataMismatch),
        wait=wait_fixed(0.5),
        stop=stop_after_delay(ctx.obj["config"]["clickhouse"]["timeout"]),
        reraise=True,
    )
    if len(replicas) > len({r.shard for r in replicas}):
        verify(_target_state, ctx, target, replicas, COUNT_ONLY)
    after = verify(_target_state, ctx, target, replicas, aggregate)
    observed = (
        sum(n for n, _ in after.values()),
        sum(c for _, c in after.values()) % (1 << 64),
    )
    if observed != expected:
        raise RuntimeError(
            f"Verification failed (rows, checksum): source {expected}, target {observed}"
        )
    return {shard: n for shard, (n, _) in after.items()}


def _source_rows(
    cluster: str, table: TableRef, columns: str, replicas: list[Replica]
) -> str:
    indexes = ", ".join(str(r.index) for r in replicas)
    view = f"view(SELECT {columns} FROM {table.sql} WHERE shardNum() IN ({indexes}))"
    return (
        f"(SELECT {columns} FROM {_all(cluster, view)} SETTINGS {AVAILABLE_SETTINGS})"
    )


def reshard_rows(
    ctx: Context, cluster: str, table: str, target_distributed: str, dry_run: bool
) -> None:
    source, distributed = map(parse_qualified_table, (table, target_distributed))
    _check_visibility(ctx, distributed, None, READ_SETTINGS)
    target = _destination(ctx, distributed)
    targets = _topology(ctx, target.cluster)
    source_tables = _local_tables(ctx, cluster, source, AVAILABLE_SETTINGS)
    sources = _current_sources(ctx, cluster, _topology(ctx, cluster), source_tables)
    target_tables = _check_receivers(ctx, source, source_tables, target, targets)
    weights = {r.shard: r.weight for r in targets}
    if not sum(weights.values()) or (len(weights) > 1 and not target.key):
        raise ValueError(
            "Multi-shard routing requires a sharding key and positive total weight"
        )
    echo(
        f"Source: {cluster}/{table} "
        + ", ".join(f"shard {r.shard} = {r.address}" for r in sources)
    )
    echo(
        f"Destination: {target_distributed} -> {target.cluster}/{target.local.display}"
    )
    echo(
        f"Sharding key: {target.key or '(single shard)'}; shard weights in order: {weights}"
    )

    insertable, aggregate = _copy_columns(
        ctx, cluster, source, sources, target, distributed, targets
    )
    names = ", ".join(map(quote_identifier, insertable))
    measured = _replica_stats(
        ctx,
        cluster,
        source,
        sources,
        COUNT_ONLY if dry_run else aggregate,
        AVAILABLE_SETTINGS,
    )
    if measured.keys() != {r.index for r in sources}:
        raise RuntimeError("Could not verify every selected source replica")
    expected = (
        sum(n for n, _ in measured.values()),
        sum(c for _, c in measured.values()) % (1 << 64),
    )
    if dry_run:
        _forecast(
            ctx,
            target.key,
            _source_rows(cluster, source, names, sources),
            weights,
            insertable,
            expected[0],
        )
        return

    marker = _claim_target(ctx, target, targets)
    try:
        _check_queues(ctx, cluster, distributed, target, marker.name)
        _check_target_replication(ctx, target, target_tables)
        _require_empty(ctx, target, targets)
    except BaseException:
        marker.unlink()
        raise
    try:
        for replica in sources:
            execute_query(
                ctx,
                f"INSERT INTO {distributed.sql} ({names}) SELECT {names} FROM {_source_rows(cluster, source, names, [replica])} "
                f"SETTINGS {WRITE_SETTINGS}, log_comment={quote_string(marker.name)}",
                format_=None,
                retry_max_attempts=1,
            )
        counts = _verify_delivery(ctx, target, targets, aggregate, expected)
        _check_queues(ctx, cluster, distributed, target)
    except (Exception, KeyboardInterrupt):
        echo(
            f"Delivery incomplete or unconfirmed. Keep {marker} until all tagged queries finish, "
            "all ingress queues are drained and the target has been reconciled.",
            err=True,
        )
        _report_target(ctx, target, targets, target_tables)
        raise
    marker.unlink()
    echo(
        f"Verified {expected[0]} rows and checksum {expected[1]}; rows by shard: {counts}"
    )
