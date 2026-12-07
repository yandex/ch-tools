"""Move a closed partition. Distributed reads can see both copies from ATTACH until DROP.

The operator must keep the partition closed to inserts, mutations and administrative
changes on both shards for the whole operation, including recovery after a failure.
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
)
from requests import RequestException

from ch_tools.chadmin.internal.object_storage.part_recovery_source import (
    TableRef,
    parse_qualified_table,
    quote_string,
)
from ch_tools.chadmin.internal.zookeeper import zk_client
from ch_tools.common.clickhouse.client import ClickhouseClient, ClickhouseError
from ch_tools.common.clickhouse.client.clickhouse_client import clickhouse_client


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
    current: bool
    problem: str


@dataclass
class Operation:
    """One versioned Keeper record per table and partition, shared by all directions."""

    zk: KazooClient
    path: str
    state: dict
    version: int | None

    @classmethod
    def load(cls, zk: KazooClient, key: str) -> "Operation":
        try:
            raw, stat = zk.get(key)
        except NoNodeError:
            return cls(zk, key, {}, None)
        state = json.loads(raw)
        if (
            not isinstance(state, dict)
            or state.get("phase") not in ("copying", "dropping", "done")
            or not all(
                isinstance(state.get(field), str) and state[field]
                for field in ("token", "snapshot", "source_host", "destination_host")
            )
        ):
            raise PartitionMoveError(f"Unrecognized partition move record at {key}")
        return cls(zk, key, state, stat.version)

    def save(self, phase: str) -> bytes:
        self.state["phase"] = phase
        raw = json.dumps(self.state).encode()
        if self.version is None:
            self.zk.create(self.path, raw, makepath=True)
            self.version = 0
        else:
            self.version = self.zk.set(self.path, raw, version=self.version).version
        return raw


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
            "SELECT uuid, engine, engine_full, create_table_query, storage_policy, "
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
        if schema.endswith(" ENGINE = " + engine):
            schema = schema[: -len(engine)] + re.sub(
                r"^ReplicatedMergeTree\('(?:\\.|[^'\\])*', '(?:\\.|[^'\\])*'\)",
                "ReplicatedMergeTree",
                engine,
                count=1,
            )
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
            f"SETTINGS log_comment={quote_string(token)}, log_queries=1, log_queries_probability=1, "
            "log_queries_min_query_duration_ms=0, log_queries_min_type='QUERY_FINISH'",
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
        identity = _digest(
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
        state = operation.state
        if operation.version is None or state["phase"] == "done":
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
            if not dry_run:
                self.execute(dest.host, "SYSTEM FLUSH LOGS query_log, part_log")
            self.read(
                "SELECT query_id, log_comment FROM system.query_log LIMIT 0", dest.host
            )
            self.read(
                "SELECT query_id, table_uuid, part_name FROM system.part_log LIMIT 0",
                dest.host,
            )
            if dry_run:
                return "ready"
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
            raw = operation.save("copying")
            for host in (source.host, dest.host):
                self.check_keeper(host, operation.path, raw)
            self.copy(source, dest, original, operation.state["token"])
        elif state["phase"] != "copying" or state["snapshot"] != identity or not target:
            raise PartitionMoveError(
                f"Unfinished operation at {operation.path} has an uncertain DROP, a different snapshot or no attached destination"
            )
        elif dry_run:
            self.verify_data(dest, target, original, state["token"])
            return "ready to resume"

        self.execute(dest.host, "SYSTEM FLUSH LOGS query_log, part_log")
        target = self.parts(dest.host)
        self.verify_data(dest, target, original, operation.state["token"])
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


def _representative(replicas: list[Replica], pinned_host: str | None) -> Replica:
    for replica in replicas:
        if replica.current and (pinned_host is None or replica.host == pinned_host):
            return replica
    raise PartitionMoveError(
        f"No current replica of shard {replicas[0].shard} matching the operation"
    )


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
            operation = Operation.load(zk, key)
            status = (
                operation.state if operation.state.get("phase") == "copying" else {}
            )
            donors = move.replicas(cluster, from_shard)
            receivers = move.replicas(cluster, to_shard)
            source = _representative(donors, status.get("source_host"))
            dest = _representative(receivers, status.get("destination_host"))
            original, target = move.parts(source.host), move.parts(dest.host)
            report.update(
                source=_summary(source, original),
                destination=_summary(dest, target),
                destination_available_bytes=dest.available,
            )
            for replicas in (donors, receivers):
                if len({r.replica_name for r in replicas}) != len(replicas) or any(
                    r.replica_count != len(replicas) or r.path != replicas[0].path
                    for r in replicas
                ):
                    raise PartitionMoveError(
                        "Cluster endpoints do not describe all distinct replicas of each shard"
                    )
            for replica in donors + receivers:
                if replica.problem:
                    raise PartitionMoveError(f"{replica.host}: {replica.problem}")
                if (replica.schema, replica.policy, replica.disk) != (
                    source.schema,
                    source.policy,
                    source.disk,
                ):
                    raise PartitionMoveError(
                        "Incompatible table schema or storage policy"
                    )
                move.check_idle(replica)
            if source.path == dest.path:
                raise PartitionMoveError("The endpoints share a replication path")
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
