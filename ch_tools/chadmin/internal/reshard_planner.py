"""Plan whole, operator-closed partitions and execute them through the verified mover."""

from dataclasses import dataclass

from click import Context

from ch_tools.chadmin.internal.object_storage.part_recovery_source import (
    parse_qualified_table,
)
from ch_tools.chadmin.internal.reshard_partitions import (
    Operation,
    PartitionMove,
    PartitionMoveError,
    _digest,
    _representative,
    reshard_partition,
)
from ch_tools.chadmin.internal.zookeeper import zk_client
from ch_tools.common.clickhouse.client.clickhouse_client import clickhouse_client
from ch_tools.common.clickhouse.client.sql import quote_string


@dataclass(frozen=True)
class Size:
    compressed: int
    on_disk: int


def partition_plan(
    inventory: dict[int, dict[str, Size]],
    available: dict[int, int],
    occupied: dict[int, set[str]],
    from_shard: int | None,
    to_shard: int | None,
    partition_id: str | None,
    drain_shard: int | None,
) -> dict:
    """Keep simulated capacity separate from the objective in compressed bytes."""
    if drain_shard is not None and (from_shard is not None or partition_id is not None):
        raise PartitionMoveError("--drain-shard addresses the entire source shard")
    source = drain_shard if drain_shard is not None else from_shard
    if any(s is not None and s not in inventory for s in (source, to_shard)) or (
        source is not None and source == to_shard
    ):
        raise PartitionMoveError(
            "Specify distinct, existing source and destination shards"
        )
    totals = {
        s: sum(v.compressed for v in parts.values()) for s, parts in inventory.items()
    }
    before = totals.copy()
    free = available.copy()
    used = {s: set(parts) | occupied[s] for s, parts in inventory.items()}
    pending = {
        (s, p): size
        for s, parts in inventory.items()
        for p, size in parts.items()
        if (source is None or s == source)
        and (partition_id is None or p == partition_id)
    }
    moves = []
    while pending:
        best = None
        for (src, pid), size in pending.items():
            for dst in inventory:
                if dst == src or (to_shard is not None and dst != to_shard):
                    continue
                if pid in used[dst] or free[dst] < size.on_disk:
                    continue
                delta = totals[src] - totals[dst]
                # Reduction in the sum of squared deviations from the fixed mean / 2.
                gain = size.compressed * (delta - size.compressed)
                if drain_shard is None and gain <= 0:
                    continue
                score = (
                    -size.on_disk if drain_shard is not None else -gain,
                    totals[dst] if drain_shard is not None else size.on_disk,
                    src,
                    dst,
                    pid,
                )
                if best is None or score < best:
                    best = score
        if best is None:
            break
        _, _, src, dst, pid = best
        size = pending.pop((src, pid))
        totals[src] -= size.compressed
        totals[dst] += size.compressed
        # DROP may not reclaim disk space before the next move.
        free[dst] -= size.on_disk
        used[dst].add(pid)
        moves.append(
            dict(
                from_shard=src,
                to_shard=dst,
                partition_id=pid,
                compressed_bytes=size.compressed,
                bytes_on_disk=size.on_disk,
            )
        )
    remaining = sorted(p for (_, p) in pending) if drain_shard is not None else []
    reason = ""
    if remaining:
        reason = "Drain plan cannot place all partitions on distinct eligible destinations with enough space"
    elif partition_id is not None and not any(
        partition_id in parts
        for s, parts in inventory.items()
        if source is None or s == source
    ):
        reason = "Requested partition is absent"
    elif not moves and pending:
        reason = "No move improves the balance with an empty destination partition and sufficient space"
    return dict(
        before=before,
        after=totals,
        remaining_skew_bytes=max(totals.values()) - min(totals.values()),
        moves=moves,
        remaining=remaining,
        blockers=(
            _placement_blockers(pending, to_shard, used, free)
            if remaining or (pending and not moves)
            else []
        ),
        reason=reason,
        status=(
            "blocked"
            if remaining or (partition_id is not None and not moves)
            else "ready"
        ),
    )


def _placement_blockers(
    pending: dict[tuple[int, str], Size],
    to_shard: int | None,
    used: dict[int, set[str]],
    free: dict[int, int],
) -> list[dict]:
    blockers = []
    for (src, pid), size in sorted(pending.items()):
        for dst in sorted(used):
            if dst == src or (to_shard is not None and dst != to_shard):
                continue
            if pid in used[dst]:
                detail = (
                    "Partition is already active, detached or reserved on the receiver"
                )
            elif free[dst] < size.on_disk:
                detail = (
                    f"Needs {size.on_disk} bytes on each replica, {free[dst]} available"
                )
            else:
                continue
            blockers.append(
                dict(from_shard=src, to_shard=dst, partition_id=pid, reason=detail)
            )
    return blockers


def _check_pending(
    ctx: Context,
    inspector: PartitionMove,
    inventory: dict[int, dict[str, Size]],
    occupied: dict[int, set[str]],
    endpoint_paths: dict[str, int],
) -> None:
    # During ATTACH..DROP both shards contain the same rows. Resolve the original
    # move before using either copy to compute the next plan.
    known = {}
    root = "/ch-tools/reshard-partitions"
    for path, shard in endpoint_paths.items():
        for pid in inventory[shard].keys() | occupied[shard]:
            known[_digest([path, pid])] = pid
            known[_digest([inspector.table.database, inspector.table.table, pid])] = pid
    with zk_client(ctx) as zk:
        if zk.exists(root):
            for name in sorted(known.keys() & set(zk.get_children(root))):
                operation = Operation.load(zk, root + "/" + name)
                if operation.state:
                    src = operation.state["from"]
                    dst = operation.state["to"]
                    if src in endpoint_paths or dst in endpoint_paths:
                        raise PartitionMoveError(
                            f"Inspect or resume partition {known[name]} from {endpoint_paths.get(src, src)} "
                            f"to {endpoint_paths.get(dst, dst)} before replanning ({operation.path})"
                        )


def reshard_partitions(
    ctx: Context,
    cluster: str,
    table: str,
    from_shard: int | None,
    to_shard: int | None,
    partition_id: str | None,
    drain_shard: int | None,
    dry_run: bool,
) -> dict:
    if (
        drain_shard is None
        and from_shard is not None
        and to_shard is not None
        and partition_id is not None
    ):
        return reshard_partition(
            ctx,
            cluster=cluster,
            table=table,
            from_shard=from_shard,
            to_shard=to_shard,
            partition_id=partition_id,
            dry_run=dry_run,
        )
    inspector = PartitionMove(clickhouse_client(ctx), parse_qualified_table(table), "")
    shards = inspector.read(
        f"SELECT DISTINCT shard_num FROM system.clusters WHERE cluster={quote_string(cluster)} ORDER BY shard_num"
    )
    if not shards:
        raise PartitionMoveError(f"Unknown cluster {cluster}")
    inventory = {}
    available = {}
    occupied = {}
    endpoint_paths = {}
    for row in shards:
        shard = int(row["shard_num"])
        replicas = inspector.replicas(cluster, shard)
        for replica in replicas:
            if replica.problem:
                raise PartitionMoveError(f"{replica.host}: {replica.problem}")
        current = _representative(replicas, None)
        if current.path in endpoint_paths:
            raise PartitionMoveError(
                f"Multiple shards use replication path {current.path}"
            )
        endpoint_paths[current.path] = shard
        parts = inspector.read(
            "SELECT partition_id, sum(data_compressed_bytes) AS compressed, sum(bytes_on_disk) AS on_disk "
            f"FROM system.parts WHERE active AND {inspector.predicate} GROUP BY partition_id",
            current.host,
        )
        inventory[shard] = {
            p["partition_id"]: Size(int(p["compressed"]), int(p["on_disk"]))
            for p in parts
        }
        available[shard] = min(r.available or 0 for r in replicas)
        occupied[shard] = {
            p["partition_id"]
            for r in replicas
            for p in inspector.read(
                f"SELECT DISTINCT partition_id FROM system.detached_parts WHERE {inspector.predicate}",
                r.host,
            )
        }
    _check_pending(ctx, inspector, inventory, occupied, endpoint_paths)
    plan = partition_plan(
        inventory, available, occupied, from_shard, to_shard, partition_id, drain_shard
    )
    for move in plan["moves"]:
        args = {k: move[k] for k in ("from_shard", "to_shard", "partition_id")}
        check = reshard_partition(
            ctx, cluster=cluster, table=table, **args, dry_run=True
        )
        if (
            check["status"] == "ready"
            and check["source"]["bytes"] != move["bytes_on_disk"]
        ):
            check.update(
                status="blocked", reason="Partition size changed during planning"
            )
        if check["status"] == "ready":
            move["snapshot"] = check["snapshot"]
        else:
            move["reason"] = check.get("reason", check["status"])
            plan.update(status="blocked", reason="A planned move failed preflight")
    if dry_run:
        return plan
    if plan["status"] == "blocked":
        raise PartitionMoveError(f"{plan['reason']}: {plan}")
    for move in plan["moves"]:
        args = {k: move[k] for k in ("from_shard", "to_shard", "partition_id")}
        reshard_partition(
            ctx,
            cluster=cluster,
            table=table,
            **args,
            expected_snapshot=move["snapshot"],
            dry_run=False,
        )
    plan["status"] = "completed"
    return plan
