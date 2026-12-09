"""Recover a single-host row transfer by publishing immutable, verified staging partitions."""

import fcntl
import hashlib
import json
import os
import re
from dataclasses import asdict
from pathlib import Path
from uuid import NAMESPACE_OID, uuid4, uuid5

from click import Context, echo

from ch_tools.chadmin.internal import reshard_rows_common as rows
from ch_tools.chadmin.internal.object_storage.part_recovery_source import (
    TableRef,
    quote_string,
)
from ch_tools.chadmin.internal.utils import execute_query


def _save(marker: Path, state: dict) -> None:
    temporary = marker.with_suffix(".tmp")
    with temporary.open("w", encoding="utf-8") as file:
        json.dump(state, file, sort_keys=True)
        file.flush()
        os.fsync(file.fileno())
    temporary.replace(marker)
    directory = os.open(marker.parent, os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def _ddl(ctx: Context, sql: str, host: str, tag: str) -> None:
    execute_query(
        ctx,
        sql,
        replica=host,
        format_=None,
        retry_max_attempts=1,
        settings={"log_comment": tag},
    )


def _read(ctx: Context, sql: str, host: str) -> list[dict]:
    return execute_query(
        ctx, f"{sql} SETTINGS {rows.READ_SETTINGS}", replica=host, format_="JSON"
    )["data"]


def _stage_engine(engine: str, generation: str, shard: int, index: int) -> str:
    if engine.startswith("ReplicatedMergeTree"):
        # Replace only the replication arguments; retain keys, policy and other settings.
        suffix = engine[len("ReplicatedMergeTree") :]
        if suffix.startswith("("):
            _, suffix = rows.split_engine_arguments(engine, len("ReplicatedMergeTree"))
        if suffix and not suffix.startswith(" "):
            raise ValueError(f"Unrecognized replicated engine: {engine}")
        return (
            f"ReplicatedMergeTree('/ch-tools/reshard-rows/{generation}/{shard}', 'r{index}')"
            + suffix
        )
    if not re.match(r"^MergeTree(?:\(\))?(?= |$)", engine):
        raise ValueError(f"Unsupported staging engine: {engine}")
    return engine


class Publication:
    def __init__(
        self,
        ctx: Context,
        target: rows.Destination,
        replicas: list[rows.Replica],
        metadata: dict[int, dict],
        aggregate: str,
        tag: str,
    ):
        self.ctx = ctx
        self.target = target
        self.replicas = replicas
        self.metadata = metadata
        self.aggregate = aggregate
        self.tag = tag
        self.hosts = {}
        for replica in replicas:
            host = replica.address.rsplit(":", 1)[0].strip("[]")
            meta = metadata[replica.index]
            info = _read(
                ctx,
                f"SELECT serverUUID() AS server_id, uuid, (SELECT engine FROM system.databases "
                f"WHERE name={quote_string(target.local.database)}) AS db_engine FROM system.tables "
                f"WHERE {rows.predicate(target.local, 'name')}",
                host,
            )
            if len(info) != 1:
                raise ValueError(f"Missing target on {host}")
            if (
                info[0]["server_id"] != meta["server_id"]
                or info[0]["uuid"] != meta["uuid"]
                or info[0]["db_engine"] != "Atomic"
            ):
                raise ValueError(f"Target endpoint or identity changed on {host}")
            if meta["dependencies"] or (meta["path"] and meta["keeper"] != "default"):
                raise ValueError(
                    f"Resumable publication requires a directly reachable Atomic target without dependent views or auxiliary Keeper on {host}"
                )
            self.hosts[replica.index] = host

    def stage(self, generation: str) -> TableRef:
        return TableRef(self.target.local.database, "_chadmin_reshard_" + generation)

    def tables(self, generation: str, *, create: bool) -> None:
        stage = self.stage(generation)
        for r in self.replicas:
            host = self.hosts[r.index]
            uid = str(
                uuid5(
                    NAMESPACE_OID,
                    generation + "/" + self.metadata[r.index]["server_id"],
                )
            )
            found = _read(
                self.ctx,
                f"SELECT uuid FROM system.tables WHERE {rows.predicate(stage, 'name')}",
                host,
            )
            if found and found != [{"uuid": uid}]:
                raise RuntimeError(
                    f"Staging table identity changed on {host}: {stage.display}"
                )
            if create and not found:
                engine = _stage_engine(
                    self.metadata[r.index]["engine_full"], generation, r.shard, r.index
                )
                _ddl(
                    self.ctx,
                    f"CREATE TABLE {stage.sql} UUID {quote_string(uid)} AS {self.target.local.sql} ENGINE={engine}",
                    host,
                    self.tag,
                )
            elif not create and found:
                _ddl(self.ctx, f"DROP TABLE {stage.sql} SYNC", host, self.tag)

    def staged(
        self, generation: str, expected: tuple[int, int]
    ) -> tuple[str, dict[str, list[int]]]:
        stage = self.stage(generation)
        partitions = set()
        by_shard: dict[int, list[int]] = {}
        endpoints = {}
        for r in self.replicas:
            host = self.hosts[r.index]
            if self.metadata[r.index]["path"]:
                _ddl(self.ctx, f"SYSTEM SYNC REPLICA {stage.sql}", host, self.tag)
            data = _read(
                self.ctx,
                f"SELECT _partition_id AS p, {self.aggregate} FROM {stage.sql} AS data GROUP BY _partition_id",
                host,
            )
            if len(data) > 1:
                raise RuntimeError(
                    "One source group produced multiple target partition IDs"
                )
            stats = [0, 0]
            if data:
                partitions.add(data[0]["p"])
                stats = [int(data[0]["n"]), int(data[0]["checksum"])]
            if by_shard.setdefault(r.shard, stats) != stats:
                raise RuntimeError(f"Staging replicas disagree on shard {r.shard}")
            endpoints[str(r.index)] = stats
        observed = (
            sum(x[0] for x in by_shard.values()),
            sum(x[1] for x in by_shard.values()) % (1 << 64),
        )
        if observed != expected or len(partitions) != 1:
            raise RuntimeError(
                f"Staged partition mismatch: {observed} vs {expected}, partition IDs {partitions}"
            )
        return partitions.pop(), endpoints

    def publish(self, marker: Path, state: dict) -> None:
        pid = quote_string(state["partition"])
        stage = self.stage(state["generation"])
        for r in self.replicas:
            host = self.hosts[r.index]
            key = str(r.index)
            expected = state["endpoints"][key]

            def read_stats(table: TableRef, endpoint: str = host) -> list[int]:
                (stat,) = _read(
                    self.ctx,
                    f"SELECT {self.aggregate} FROM {table.sql} AS data WHERE _partition_id={pid}",
                    endpoint,
                )
                return [int(stat["n"]), int(stat["checksum"])]

            actual = read_stats(self.target.local)
            if actual != expected:
                if (
                    actual != [0, 0]
                    or key in state["published"]
                    or read_stats(stage) != expected
                ):
                    raise RuntimeError(
                        f"Partition {pid} on {host} differs from its publication record"
                    )
                _ddl(
                    self.ctx,
                    f"ALTER TABLE {self.target.local.sql} REPLACE PARTITION ID {pid} FROM {stage.sql} "
                    f"SETTINGS alter_sync=2, log_comment={quote_string(self.tag)}",
                    host,
                    self.tag,
                )
                if read_stats(self.target.local) != expected:
                    raise RuntimeError(
                        f"Partition {pid} failed publication verification on {host}"
                    )
            if key not in state["published"]:
                state["published"].append(key)
                _save(marker, state)


def copy_partitions(  # pylint: disable=too-many-locals
    ctx: Context,
    cluster: str,
    source: TableRef,
    sources: list[rows.Replica],
    source_tables: dict[int, dict],
    distributed: TableRef | None,
    target: rows.Destination,
    targets: list[rows.Replica],
    target_tables: dict[int, dict],
    names: str,
    aggregate: str,
    expected: tuple[int, int],
    dry_run: bool,
) -> None:
    keys = {m["partition_key"] for m in target_tables.values()}
    if len(keys) != 1:
        raise ValueError("Receivers disagree on the destination partition key")
    partition_key = keys.pop()
    selector = f"hex(sipHash128(tuple({partition_key})))" if partition_key else "'all'"
    group_expression = selector
    projection = names
    if all(source_tables[r.index]["partition_key"] == partition_key for r in sources):
        # Push the native partition ID down to each donor for MergeTree pruning.
        selector = "_partition_id"
        group_expression = "_partition_id"
        projection += ", _partition_id"
    source_sql = rows.source_rows(cluster, source, projection, sources)
    groups = rows.read_rows(
        ctx,
        f"SELECT {group_expression} AS bucket, {aggregate} FROM {source_sql} AS data GROUP BY {group_expression} ORDER BY bucket",
        rows.READ_SETTINGS + ", prefer_column_name_to_alias=1",
    )
    manifest = [(g["bucket"], int(g["n"]), int(g["checksum"])) for g in groups]
    if (
        sum(n for _, n, _ in manifest),
        sum(c for _, _, c in manifest) % (1 << 64),
    ) != expected:
        raise RuntimeError("Source changed during partition discovery")
    marker = rows.marker_path(ctx, target)
    identity = [
        asdict(target),
        cluster,
        asdict(source),
        [asdict(r) for r in sources + targets],
        [
            (i, m["server_id"], m["uuid"], m["ddl_hash"])
            for tables in (source_tables, target_tables)
            for i, m in sorted(tables.items())
        ],
        manifest,
    ]
    signature = hashlib.sha256(
        json.dumps(identity, sort_keys=True).encode()
    ).hexdigest()
    publication = Publication(
        ctx, target, targets, target_tables, aggregate, marker.name
    )
    if dry_run:
        for bucket, n, _ in manifest:
            echo(f"Target partition group {bucket}: {n} rows")
        return
    marker.parent.mkdir(parents=True, exist_ok=True)
    with marker.with_suffix(".lock").open("a", encoding="utf-8") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        rows.check_queues(ctx, cluster, distributed, target, marker.name)
        rows.check_target_replication(ctx, target, target_tables)
        if marker.exists():
            try:
                state = json.loads(marker.read_text(encoding="utf-8"))
            except ValueError as exc:
                raise RuntimeError(
                    f"Reconcile the earlier unconfirmed reshard marker {marker}"
                ) from exc
            if state.get("signature") != signature:
                raise RuntimeError(
                    f"Source, schema, endpoints or route changed since {marker}"
                )
        else:
            rows.require_empty(ctx, target, targets)
            rows.claim_target(ctx, target, targets)
            state = {"signature": signature, "next": 0}
            _save(marker, state)
        for index in range(state["next"], len(manifest)):
            bucket, n, checksum = manifest[index]
            if state.get("phase") != "publish":
                if state.get("generation"):
                    publication.tables(state["generation"], create=False)
                state.update(generation=uuid4().hex, phase="load")
                _save(marker, state)
                publication.tables(state["generation"], create=True)
                stage = publication.stage(state["generation"])
                for replica in sources:
                    data = rows.source_rows(
                        cluster,
                        source,
                        names,
                        [replica],
                        f"{selector}={quote_string(bucket)}",
                    )
                    execute_query(
                        ctx,
                        f"INSERT INTO {target.route(stage)} ({names}) SELECT {names} FROM {data} "
                        f"SETTINGS {rows.WRITE_SETTINGS}, log_comment={quote_string(marker.name)}",
                        format_=None,
                        retry_max_attempts=1,
                    )
                pid, endpoints = publication.staged(state["generation"], (n, checksum))
                state.update(
                    phase="publish", partition=pid, endpoints=endpoints, published=[]
                )
                _save(marker, state)
            publication.publish(marker, state)
            # Publishing is already verified on every endpoint; cleanup can be retried.
            publication.tables(state["generation"], create=False)
            state = {"signature": signature, "next": index + 1}
            _save(marker, state)
            echo(f"Verified target partition {index+1}/{len(manifest)}")
        rows.verify_delivery(ctx, target, targets, aggregate, expected)
        rows.check_queues(ctx, cluster, distributed, target)
        marker.unlink()
