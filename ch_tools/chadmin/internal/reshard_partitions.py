"""Move a closed partition. Distributed reads can see both copies from ATTACH until DROP.

The operator must keep the partition closed to inserts, mutations and administrative
changes on both shards for the whole operation, including recovery after a failure.
Dry runs flush the receiver's diagnostic logs to check current provenance evidence.
A lost ATTACH response is recoverable while the original parts and the receiver's
query_log and part_log identify the copy. A partial FETCH or an uncertain DROP
requires inspection of both shards and the Keeper record in operation_path.
"""

import hashlib
import json
import re
from collections import Counter
from dataclasses import dataclass
from uuid import uuid4

from click import Context
from kazoo.client import KazooClient
from kazoo.exceptions import (
    BadVersionError,
    KazooException,
    NodeExistsError,
    NoNodeError,
    RolledBackError,
)
from requests import RequestException

from ch_tools.chadmin.internal.object_storage.part_recovery_source import (
    parse_qualified_table,
)
from ch_tools.chadmin.internal.zookeeper import zk_client
from ch_tools.common.clickhouse.client import ClickhouseClient, ClickhouseError
from ch_tools.common.clickhouse.client.clickhouse_client import clickhouse_client
from ch_tools.common.clickhouse.client.sql import TableRef, quote_string
from ch_tools.common.utils import version_ge

LOG_SETTINGS = (
    "log_queries=1, log_queries_probability=1, "
    "log_queries_min_query_duration_ms=0, log_queries_min_type='QUERY_FINISH'"
)


class PartitionMoveError(ValueError):
    """The operation cannot safely advance."""


def _digest(value: object) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


@dataclass
class Replica:  # pylint: disable=too-many-instance-attributes
    shard: int
    host: str
    path: str
    uuid: str
    schema: str
    definition_hash: str
    policy: str
    disk: str
    available: int | None
    replica_name: str
    replica_count: int
    server_version: str
    current: bool
    problem: str


@dataclass
class Operation:
    """Versioned Keeper claims for the donor and receiver of one partition."""

    zk: KazooClient
    versions: dict[str, int | None]
    state: dict

    @property
    def path(self) -> str:
        return next(iter(self.versions))

    @classmethod
    def load(cls, zk: KazooClient, *keys: str) -> "Operation":
        versions: dict[str, int | None] = {}
        states: list[dict] = []
        for key in keys:
            try:
                raw, stat = zk.get(key)
            except NoNodeError:
                versions[key] = None
                states.append({})
                continue
            versions[key] = stat.version
            state = json.loads(raw)
            if (
                not isinstance(state, dict)
                or state.get("phase") not in ("prepared", "copying", "dropping", "done")
                or not all(
                    isinstance(state.get(field), str) and state[field]
                    for field in (
                        "token",
                        "snapshot",
                        "source_host",
                        "destination_host",
                        "from",
                        "to",
                    )
                )
            ):
                raise PartitionMoveError(f"Unrecognized partition move record at {key}")
            states.append(state if state["phase"] != "done" else {})
        if any(state != states[0] for state in states):
            raise PartitionMoveError(
                "A shard is already reserved by another partition move"
            )
        return cls(zk, versions, states[0])

    def save(self, phase: str) -> None:
        self.state["phase"] = phase
        raw = json.dumps(self.state).encode()
        if None in self.versions.values():
            self.zk.ensure_path(self.path.rsplit("/", 1)[0])
        # Claim both endpoints atomically, including for overlapping cluster aliases.
        txn = self.zk.transaction()
        for key, version in self.versions.items():
            if version is None:
                txn.create(key, raw)
            else:
                txn.set_data(key, raw, version=version)
        results = txn.commit()
        errors = [r for r in results if isinstance(r, Exception)]
        if errors:
            raise next(
                (e for e in errors if not isinstance(e, RolledBackError)), errors[0]
            )
        self.versions = {k: 0 if v is None else v + 1 for k, v in self.versions.items()}


class PartitionMove:
    def __init__(self, client: ClickhouseClient, table: TableRef, partition_id: str):
        self.client = client
        self.table = table
        self.partition_id = partition_id
        self.predicate = f"database = {quote_string(table.database)} AND table = {quote_string(table.table)}"
        self.table_filter = f"database = {quote_string(table.database)} AND name = {quote_string(table.table)}"
        self.part_filter = (
            f"{self.predicate} AND partition_id = {quote_string(partition_id)}"
        )
        self.partition = f"PARTITION ID {quote_string(partition_id)}"

    def read(self, sql: str, host: str | None = None) -> list[dict]:
        return self.client.query_json_data(sql, host=host, compact=False)

    def execute(self, host: str, sql: str) -> None:
        # A lost response to an ALTER must be reconciled before another attempt.
        self.client.query(sql, host=host, retry_max_attempts=1)

    def replicas(self, cluster: str, shard: int) -> list[Replica]:
        endpoints = self.read(
            "SELECT host_name, port FROM system.clusters "
            f"WHERE cluster = {quote_string(cluster)} AND shard_num = {int(shard)} ORDER BY replica_num"
        )
        if not endpoints:
            raise PartitionMoveError(f"Unknown shard {shard} in cluster {cluster}")
        return [
            self.inspect(cluster, shard, row["host_name"], row["port"])
            for row in endpoints
        ]

    def inspect(self, cluster: str, shard: int, host: str, port: int) -> Replica:
        tables = self.read(
            "SELECT uuid, engine, engine_full, create_table_query, storage_policy, version() AS server_version, "
            f"hex(sipHash128(create_table_query)) AS definition_hash FROM system.tables WHERE {self.table_filter} "
            "SETTINGS show_table_uuid_in_table_create_query_if_not_nil = 0",
            host,
        )
        if not tables or tables[0]["engine"] != "ReplicatedMergeTree":
            raise PartitionMoveError(
                f"{host} requires a local ReplicatedMergeTree table"
            )
        meta = tables[0]
        # Only the two replication arguments may differ. Preserve literals, keys,
        # codecs, defaults and table settings byte-for-byte in the canonical DDL.
        schema = meta["create_table_query"]
        engine = meta["engine_full"]
        clause = " ENGINE = " + engine
        if schema.count(clause) == 1:
            normalized_engine = re.sub(
                r"^ReplicatedMergeTree\('(?:\\.|[^'\\])*', '(?:\\.|[^'\\])*'\)",
                "ReplicatedMergeTree",
                engine,
                count=1,
            )
            schema = schema.replace(clause, " ENGINE = " + normalized_engine, 1)
        (replica,) = self.read(
            "SELECT replica_name, zookeeper_name, zookeeper_path, total_replicas, active_replicas, "
            "NOT is_readonly AND NOT is_session_expired AND NOT future_parts AND NOT parts_to_check "
            "AND queue_size = 0 AND absolute_delay = 0 AS current, "
            f"(SELECT count() FROM system.clusters WHERE cluster = {quote_string(cluster)} AND shard_num = {shard} "
            f"AND host_name = {quote_string(host)} AND port = {int(port)} AND is_local) AS local_endpoint, "
            f"log_pointer, log_max_index FROM system.replicas WHERE {self.predicate}",
            host,
        )
        disks = self.read(
            "SELECT name, type, is_remote, is_read_only, is_write_once, is_encrypted, is_broken, unreserved_space, total_space "
            "FROM system.disks WHERE name IN (SELECT arrayJoin(disks) FROM system.storage_policies "
            f"WHERE policy_name = {quote_string(meta['storage_policy'])})",
            host,
        )
        problem = ""
        disk = {}
        if len(disks) == 1:
            disk = disks[0]
        local_disk = (
            disk.get("type") == "Local"
            and not disk["is_remote"]
            and not disk["is_broken"]
        )
        if (
            not local_disk
            or disk["is_read_only"]
            or disk["is_write_once"]
            or disk["is_encrypted"]
        ):
            problem = "requires a single writable unencrypted local disk (remote and zero-copy storage are unsupported)"
        elif meta["uuid"] == "00000000-0000-0000-0000-000000000000":
            problem = "requires a persistent table UUID"
        elif re.search(r"\bTTL\b", schema, re.I):
            problem = "TTL may change the closed partition during transfer"
        elif (
            int(replica["local_endpoint"]) != 1
            or replica["zookeeper_name"] != "default"
        ):
            problem = (
                "requires a matching local cluster endpoint and the default Keeper"
            )
        elif replica["active_replicas"] != replica["total_replicas"]:
            problem = "some table replicas are inactive"
        pointer, last = int(replica["log_pointer"]), int(replica["log_max_index"])
        caught_up = pointer > last
        if pointer == last == 0:
            # Empty log and a pending first entry both report log_max_index = 0.
            caught_up = not self.read(
                f"SELECT name FROM system.zookeeper WHERE path = {quote_string(replica['zookeeper_path'] + '/log')} LIMIT 1",
                host,
            )
        return Replica(
            shard,
            host,
            replica["zookeeper_path"],
            meta["uuid"],
            schema,
            meta["definition_hash"],
            meta["storage_policy"],
            disk.get("name", ""),
            (
                int(disk["unreserved_space"])
                if local_disk
                and 0 < int(disk["total_space"]) < 2**64 - 1
                and int(disk["unreserved_space"]) < 2**64 - 1
                else None
            ),
            replica["replica_name"],
            replica["total_replicas"],
            meta["server_version"],
            bool(replica["current"]) and caught_up,
            problem,
        )

    def parts(self, host: str) -> list[dict]:
        return self.read(
            "SELECT name, rows, bytes_on_disk, hash_of_all_files AS checksum, disk_name, has_lightweight_delete "
            f"FROM system.parts WHERE active AND {self.part_filter} ORDER BY name",
            host,
        )

    def detached(self, host: str) -> list[str]:
        return [
            p["name"]
            for p in self.read(
                f"SELECT name FROM system.detached_parts WHERE {self.part_filter} ORDER BY name",
                host,
            )
        ]

    def check_idle(self, replica: Replica) -> None:
        (row,) = self.read(
            f"SELECT (SELECT count() FROM system.merges WHERE {self.part_filter}) AS merges, "
            f"(SELECT count() FROM system.mutations WHERE {self.predicate} AND NOT is_done) AS mutations, "
            f"(SELECT count() FROM system.parts WHERE {self.predicate} AND active "
            "AND startsWith(partition_id, 'patch-')) AS patches, "
            f"(SELECT count() FROM system.tables WHERE {self.table_filter} AND uuid = {quote_string(replica.uuid)} "
            f"AND hex(sipHash128(create_table_query)) = {quote_string(replica.definition_hash)}) != 1 AS changed "
            "SETTINGS show_table_uuid_in_table_create_query_if_not_nil = 0",
            replica.host,
        )
        if any(int(n) for n in row.values()):
            raise PartitionMoveError(
                f"Active merge, unfinished mutation, patch parts or changed table on {replica.host}"
            )

    def verify_origin(self, dest: Replica, parts: list[dict], token: str) -> None:
        events = self.read(
            "SELECT query_id, groupArray(part_name) AS names FROM system.part_log "
            f"WHERE table_uuid = {quote_string(dest.uuid)} AND event_type = 'NewPart' AND error = 0 "
            "AND query_id IN (SELECT query_id FROM system.query_log WHERE type = 'QueryFinish' "
            f"AND query_kind = 'Alter' AND log_comment = {quote_string(token)}) GROUP BY query_id",
            dest.host,
        )
        if len(events) != 1 or sorted(events[0]["names"]) != [p["name"] for p in parts]:
            raise PartitionMoveError(
                "Cannot prove that this ATTACH created all active destination parts"
            )

    def verify_data(
        self, dest: Replica, target: list[dict], original: list[dict], token: str
    ) -> None:
        def contents(parts: list[dict]) -> Counter:
            return Counter((p["rows"], p["checksum"]) for p in parts)

        if not target or contents(target) != contents(original):
            raise PartitionMoveError(
                "Destination part checksums or rows differ from the source"
            )
        self.verify_origin(dest, target, token)

    def flush_provenance_logs(self, dest: Replica) -> None:
        if version_ge(dest.server_version, "25.2"):
            self.execute(dest.host, "SYSTEM FLUSH LOGS query_log")
            self.execute(dest.host, "SYSTEM FLUSH LOGS part_log")
        else:
            self.execute(dest.host, "SYSTEM FLUSH LOGS")

    def check_provenance_logs(self, dest: Replica) -> None:
        token = quote_string("chadmin-probe-" + uuid4().hex)
        self.read(f"SELECT 1 SETTINGS log_comment={token}, {LOG_SETTINGS}", dest.host)
        # Newer servers log the query_log part created by this flush. Older
        # servers exclude system tables, so require a NewPart from this uptime.
        self.flush_provenance_logs(dest)
        events = self.read(
            "SELECT query_id, table_uuid, part_name FROM system.part_log WHERE event_type = 'NewPart' AND error = 0 "
            "AND event_time_microseconds >= now64(6) - toIntervalSecond(uptime()) AND EXISTS ("
            "SELECT 1 FROM system.query_log WHERE type = 'QueryFinish' AND query_kind = 'Select' AND query_id != '' "
            f"AND log_comment = {token} LIMIT 1) LIMIT 1",
            dest.host,
        )
        if not events:
            raise PartitionMoveError(
                "Destination query_log and part_log must record fresh provenance events"
            )

    def check_files(self, dest: Replica) -> None:
        result = self.read(f"CHECK TABLE {self.table.sql} {self.partition}", dest.host)
        if not result or any(
            int(r.get("result", r.get("is_passed", 0))) != 1 for r in result
        ):
            raise PartitionMoveError("Destination partition failed CHECK TABLE")

    def check_keeper(self, host: str, key: str, record: bytes) -> None:
        parent, name = key.rsplit("/", 1)
        rows = self.read(
            f"SELECT value FROM system.zookeeper WHERE path = {quote_string(parent)} AND name = {quote_string(name)}",
            host,
        )
        if rows != [{"value": record.decode()}]:
            raise PartitionMoveError(
                f"{host} cannot confirm the operation in its default Keeper"
            )

    def copy(
        self, source: Replica, dest: Replica, original: list[dict], token: str
    ) -> None:
        if (
            self.parts(source.host) != original
            or self.parts(dest.host)
            or self.detached(dest.host)
        ):
            raise PartitionMoveError("Source or destination changed before FETCH")
        self.execute(
            dest.host,
            f"ALTER TABLE {self.table.sql} FETCH {self.partition} FROM {quote_string(source.path)}",
        )
        if self.detached(dest.host) != [p["name"] for p in original] or self.parts(
            dest.host
        ):
            raise PartitionMoveError(
                "Fetched detached parts differ from the planned source or destination changed"
            )
        self.execute(
            dest.host,
            f"ALTER TABLE {self.table.sql} ATTACH {self.partition} "
            f"SETTINGS log_comment={quote_string(token)}, {LOG_SETTINGS}",
        )

    def transfer(
        self,
        operation: Operation,
        source: Replica,
        dest: Replica,
        donors: list[Replica],
        receivers: list[Replica],
        original: list[dict],
        target: list[dict],
        dry_run: bool,
    ) -> str:
        identity = _snapshot(source, dest, original)
        state = operation.state
        if state and (state["snapshot"] != identity or state["phase"] == "dropping"):
            raise PartitionMoveError(
                f"Unfinished operation at {operation.path} has an uncertain DROP or a different snapshot"
            )
        if not state or state["phase"] == "prepared":
            if target:
                raise PartitionMoveError(
                    "Destination partition already exists with unknown origin"
                )
            if self.detached(dest.host):
                raise PartitionMoveError(
                    "Destination already has detached parts for this partition"
                )
            required_bytes = sum(int(p["bytes_on_disk"]) for p in original)
            if any(
                r.available is None or r.available < required_bytes for r in receivers
            ):
                raise PartitionMoveError(
                    "Insufficient or unknown available space on the destination"
                )
            self.check_provenance_logs(dest)
            if dry_run:
                return "ready"
            if not state:
                operation.state = {
                    "snapshot": identity,
                    "token": "chadmin-reshard-" + uuid4().hex,
                    "table": self.table.display,
                    "partition_id": self.partition_id,
                    "from": source.path,
                    "to": dest.path,
                    "source_host": source.host,
                    "destination_host": dest.host,
                }
                operation.save("prepared")
            raw = json.dumps(operation.state).encode()
            for host in (source.host, dest.host):
                self.check_keeper(host, operation.path, raw)
            # No worker may issue FETCH until it wins this versioned transition.
            operation.save("copying")
            self.copy(source, dest, original, operation.state["token"])
        elif not target:
            raise PartitionMoveError(
                f"Unfinished FETCH or ATTACH at {operation.path} requires inspection"
            )

        self.flush_provenance_logs(dest)
        target = self.parts(dest.host)
        self.verify_data(dest, target, original, operation.state["token"])
        if dry_run:
            return "ready to resume"
        self.check_files(dest)
        for replicas, expected in ((receivers, target), (donors, original)):
            for replica in replicas:
                if replica.host not in (dest.host, source.host):
                    self.execute(
                        replica.host,
                        f"SYSTEM SYNC REPLICA {self.table.sql} LIGHTWEIGHT",
                    )
                self.check_idle(replica)
                if self.parts(replica.host) != expected:
                    raise PartitionMoveError(
                        f"Active parts on {replica.host} changed or differ across replicas before DROP"
                    )

        # Keep the znode version monotonic across operations. Exactly one worker
        # can claim the destructive step, even after a timeout or session loss.
        operation.save("dropping")
        self.execute(
            source.host,
            f"ALTER TABLE {self.table.sql} DROP {self.partition} SETTINGS alter_sync=2",
        )
        if any(int(p["rows"]) for p in self.parts(source.host)):
            raise PartitionMoveError("Source still has active rows after DROP")
        operation.save("done")
        return "moved"


def _snapshot(source: Replica, dest: Replica, original: list[dict]) -> str:
    return _digest(
        [
            source.path,
            source.uuid,
            dest.path,
            dest.uuid,
            dest.host,
            source.schema,
            original,
        ]
    )


def _representative(replicas: list[Replica], pinned_host: str | None) -> Replica:
    for replica in replicas:
        if replica.current and (pinned_host is None or replica.host == pinned_host):
            return replica
    raise PartitionMoveError(
        f"No current replica of shard {replicas[0].shard} matching the operation"
    )


def _validate_replicas(
    move: PartitionMove,
    source: Replica,
    donors: list[Replica],
    receivers: list[Replica],
) -> None:
    for replica in donors + receivers:
        if replica.problem:
            raise PartitionMoveError(f"{replica.host}: {replica.problem}")
    for replicas in (donors, receivers):
        if len({r.replica_name for r in replicas}) != len(replicas) or any(
            r.replica_count != len(replicas) or r.path != replicas[0].path
            for r in replicas
        ):
            raise PartitionMoveError(
                "Cluster endpoints do not describe all distinct replicas of each shard"
            )
    for replica in donors + receivers:
        if (replica.schema, replica.policy, replica.disk) != (
            source.schema,
            source.policy,
            source.disk,
        ):
            raise PartitionMoveError("Incompatible table schema or storage policy")
        move.check_idle(replica)


def _summary(replica: Replica, parts: list[dict]) -> dict:
    return {
        "shard": replica.shard,
        "host": replica.host,
        "parts": len(parts),
        "rows": sum(int(p["rows"]) for p in parts),
        "bytes": sum(int(p["bytes_on_disk"]) for p in parts),
    }


def reshard_partition(
    ctx: Context,
    *,
    cluster: str,
    table: str,
    from_shard: int,
    to_shard: int,
    partition_id: str,
    dry_run: bool,
    expected_snapshot: str | None = None,
) -> dict:
    """Move one partition closed to writes and mutations, including during recovery.

    Distributed reads can see both copies between ATTACH and donor cleanup.
    """
    ref = parse_qualified_table(table)
    if (
        "\\" in table
        or not partition_id
        or from_shard == to_shard
        or min(from_shard, to_shard) < 1
    ):
        raise PartitionMoveError(
            "Specify a qualified table, a partition ID and two distinct positive shard numbers"
        )
    move = PartitionMove(clickhouse_client(ctx), ref, partition_id)
    key = "/ch-tools/reshard-partitions/" + _digest(
        [ref.database, ref.table, partition_id]
    )
    report = {
        "cluster": cluster,
        "table": table,
        "partition_id": partition_id,
        "from_shard": from_shard,
        "to_shard": to_shard,
        "destination_available_bytes": None,
        "operation_path": key,
        "visibility": "Distributed reads can see both copies between ATTACH and donor cleanup.",
    }
    try:
        with zk_client(ctx) as zk:
            donors = move.replicas(cluster, from_shard)
            receivers = move.replicas(cluster, to_shard)
            endpoints = (donors[0].path, receivers[0].path)
            if endpoints[0] == endpoints[1]:
                raise PartitionMoveError("The endpoints share a replication path")
            # Honour unfinished moves written before claims were keyed by replication path.
            legacy = Operation.load(zk, key)
            if legacy.state and set(endpoints).intersection(
                (legacy.state["from"], legacy.state["to"])
            ):
                if endpoints != (legacy.state["from"], legacy.state["to"]):
                    raise PartitionMoveError(
                        f"A shard is already reserved by the operation at {key}"
                    )
                operation = legacy
            else:
                keys = [
                    "/ch-tools/reshard-partitions/" + _digest([path, partition_id])
                    for path in endpoints
                ]
                key = report["operation_path"] = keys[0]
                operation = Operation.load(zk, *keys)
            source = _representative(donors, operation.state.get("source_host"))
            dest = _representative(receivers, operation.state.get("destination_host"))
            original, target = move.parts(source.host), move.parts(dest.host)
            snapshot = _snapshot(source, dest, original)
            if expected_snapshot is not None and snapshot != expected_snapshot:
                raise PartitionMoveError(
                    "Source parts or endpoints changed since planning"
                )
            report.update(
                snapshot=snapshot,
                source=_summary(source, original),
                destination=_summary(dest, target),
                destination_available_bytes=dest.available,
            )
            _validate_replicas(move, source, donors, receivers)
            if not original or not any(int(p["rows"]) for p in original):
                raise PartitionMoveError("Source partition is absent or empty")
            if any(
                not re.fullmatch(r"[a-fA-F0-9]{32}", p["checksum"])
                or int(p["checksum"], 16) == 0
                or p["has_lightweight_delete"]
                or p["disk_name"] != source.disk
                for p in original
            ):
                raise PartitionMoveError(
                    "Source part checksums or storage cannot be verified, or parts contain lightweight deletes"
                )
            report["status"] = move.transfer(
                operation, source, dest, donors, receivers, original, target, dry_run
            )
    except (BadVersionError, NodeExistsError) as exc:
        raise PartitionMoveError(
            f"Another worker advanced the operation at {key}"
        ) from exc
    except (
        ValueError,
        ClickhouseError,
        KazooException,
        RequestException,
        RuntimeError,
    ) as exc:
        if not dry_run:
            raise PartitionMoveError(f"{exc} (operation {key})") from exc
        report.update(status="blocked", reason=str(exc))
    return report
