"""Redistribute fixed history using the routing of the destination cluster."""

import re
from typing import Optional

from click import Context, echo

from ch_tools.chadmin.internal import reshard_rows_common as shared
from ch_tools.chadmin.internal.object_storage.part_recovery_source import (
    parse_qualified_table,
)
from ch_tools.chadmin.internal.reshard_rows_resume import copy_partitions
from ch_tools.chadmin.internal.utils import execute_query
from ch_tools.common.clickhouse.client.sql import quote_identifier, quote_string


def _validate_key(expression: str) -> None:
    """Keep operator SQL inside the sharding expression of the cluster function."""
    # Quotes may legitimately contain delimiters, comments or SQL keywords.
    bare = shared.mask_sql_quotes(expression)
    if (
        not bare.strip()
        or not re.fullmatch(r"[\w\s.,()+*/%<>=!&|^~?:\[\]-]+", bare)
        or re.search(r"--|/\*|\*/|\b(?:SELECT|SETTINGS|UNION)\b", bare, re.I)
    ):
        raise ValueError("Expected a single scalar sharding expression")
    closing = []
    for token in bare:
        if token in "([":
            closing.append(")" if token == "(" else "]")
        elif token in ")]" and (not closing or closing.pop() != token):
            raise ValueError("Unbalanced sharding expression")
    if closing:
        raise ValueError("Unbalanced sharding expression")


def reshard_rows(  # pylint: disable=too-many-locals
    ctx: Context,
    cluster: str,
    table: str,
    target_distributed: Optional[str],
    dry_run: bool,
    target_cluster: Optional[str] = None,
    target_table: Optional[str] = None,
    sharding_key: Optional[str] = None,
    resumable: bool = False,
) -> None:
    source = parse_qualified_table(table)
    distributed = (
        parse_qualified_table(target_distributed) if target_distributed else None
    )
    if distributed and not any((target_cluster, target_table, sharding_key)):
        shared.check_visibility(ctx, distributed, None, shared.READ_SETTINGS)
        target = shared.destination(ctx, distributed)
        route = distributed.sql
    elif not distributed and target_cluster and target_table and sharding_key:
        _validate_key(sharding_key)
        target = shared.Destination(
            target_cluster, parse_qualified_table(target_table), sharding_key
        )
        route = target.route(target.local)
    else:
        raise ValueError(
            "Specify --target-distributed or all of --target-cluster, --target-table and --sharding-key"
        )
    targets = shared.topology(ctx, target.cluster)
    source_tables = shared.local_tables(ctx, cluster, source, shared.AVAILABLE_SETTINGS)
    sources = shared.current_sources(
        ctx, cluster, shared.topology(ctx, cluster), source_tables
    )
    target_tables = shared.check_receivers(ctx, source, source_tables, target, targets)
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
        f"Destination: {target_distributed or route} -> {target.cluster}/{target.local.display}"
    )
    echo(
        f"Sharding key: {target.key or '(single shard)'}; shard weights in order: {weights}"
    )

    insertable, aggregate = shared.copy_columns(
        ctx, cluster, source, sources, target, distributed, targets
    )
    names = ", ".join(map(quote_identifier, insertable))
    measured = shared.replica_stats(
        ctx,
        cluster,
        source,
        sources,
        shared.COUNT_ONLY if dry_run else aggregate,
        shared.AVAILABLE_SETTINGS,
    )
    if measured.keys() != {r.index for r in sources}:
        raise RuntimeError("Could not verify every selected source replica")
    expected = (
        sum(n for n, _ in measured.values()),
        sum(c for _, c in measured.values()) % (1 << 64),
    )
    if dry_run:
        shared.forecast(
            ctx,
            target.key,
            shared.source_rows(cluster, source, names, sources),
            weights,
            insertable,
            expected[0],
        )
        if not resumable:
            return

    if resumable:
        if "_partition_id" in insertable:
            raise ValueError(
                "Reserved partition column conflicts with resumable transfer"
            )
        copy_partitions(
            ctx,
            cluster,
            source,
            sources,
            source_tables,
            distributed,
            target,
            targets,
            target_tables,
            names,
            shared.COUNT_ONLY if dry_run else aggregate,
            expected,
            dry_run,
        )
        return
    marker = shared.claim_target(ctx, target, targets)
    try:
        shared.check_queues(ctx, cluster, distributed, target, marker.name)
        shared.check_target_replication(ctx, target, target_tables)
        shared.require_empty(ctx, target, targets)
    except BaseException:
        marker.unlink()
        raise
    try:
        for replica in sources:
            execute_query(
                ctx,
                f"INSERT INTO {route} ({names}) SELECT {names} FROM {shared.source_rows(cluster, source, names, [replica])} "
                f"SETTINGS {shared.WRITE_SETTINGS}, log_comment={quote_string(marker.name)}",
                format_=None,
                retry_max_attempts=1,
            )
        counts = shared.verify_delivery(ctx, target, targets, aggregate, expected)
        shared.check_queues(ctx, cluster, distributed, target)
    except (Exception, KeyboardInterrupt):
        echo(
            f"Delivery incomplete or unconfirmed. Keep {marker} until all tagged queries finish, "
            "all ingress queues are drained and the target has been reconciled.",
            err=True,
        )
        shared.report_target(ctx, target, targets, target_tables)
        raise
    marker.unlink()
    echo(
        f"Verified {expected[0]} rows and checksum {expected[1]}; rows by shard: {counts}"
    )
