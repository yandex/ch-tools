# pylint: disable=too-many-lines
import os
import sys
from collections import OrderedDict
from typing import Any, Dict, List, Optional

from cloup import Choice, Context, argument, group, option, option_group, pass_context
from cloup.constraints import (
    AnySet,
    If,
    IsSet,
    RequireAtLeast,
    RequireExactly,
    accept_none,
    constraint,
    require_all,
    require_one,
)

from ch_tools.chadmin.cli.chadmin_group import Chadmin
from ch_tools.chadmin.internal.clickhouse_disks import CLICKHOUSE_PATH
from ch_tools.chadmin.internal.reshard_planner import reshard_partitions
from ch_tools.chadmin.internal.reshard_rows import reshard_rows
from ch_tools.chadmin.internal.system import match_ch_version
from ch_tools.chadmin.internal.table import (
    attach_table,
    check_schema_equality_in_cluster,
    check_table,
    delete_detached_table,
    delete_table,
    detach_table,
    get_info_from_system_tables,
    get_table,
    get_table_uuids_from_cluster,
    get_tables_names_from_system_tables,
    list_table_columns,
    list_tables,
    materialize_ttl,
)
from ch_tools.chadmin.internal.table_metadata_manager import TableMetadataManager
from ch_tools.chadmin.internal.table_metadata_parser import TableMetadataParser
from ch_tools.chadmin.internal.table_schema_diff import compare_schemas
from ch_tools.chadmin.internal.utils import execute_query
from ch_tools.chadmin.internal.zookeeper import get_table_shared_id
from ch_tools.common import logging
from ch_tools.common.cli.formatting import format_bytes, print_response
from ch_tools.common.clickhouse.config import get_clickhouse_config, get_cluster_name

FIELD_FORMATTERS = {
    "disk_size": format_bytes,
    "uncompressed_size": format_bytes,
}


@group("table", cls=Chadmin)
def table_group() -> None:
    """Commands to manage tables."""
    pass


@table_group.command("reshard")
@option("--mode", required=True, type=Choice(["rows", "partitions"]))
@option("--cluster", required=True, help="Source cluster.")
@option("--table", required=True, metavar="DB.LOCAL", help="Local source table.")
@option(
    "--target-distributed",
    metavar="DB.DISTRIBUTED",
    help="Distributed table pointing at the empty destination.",
)
@option("--target-cluster", help="Target cluster for a generated Distributed route.")
@option(
    "--target-table",
    metavar="DB.LOCAL",
    help="Local receiver table for the generated route.",
)
@option("--sharding-key", help="ClickHouse expression for the generated route.")
@option(
    "--resumable",
    is_flag=True,
    help="Stage and publish one target partition at a time. Repeat on the same host to resume.",
)
@option("--from-shard", type=int, help="Limit partition moves to this donor.")
@option("--to-shard", type=int, help="Limit partition moves to this receiver.")
@option("--partition-id", help="Move only this closed partition ID.")
@option(
    "--drain-shard",
    type=int,
    help="Plan evacuation of all partitions of the selected table on this shard.",
)
@option(
    "-n",
    "--dry-run",
    is_flag=True,
    help="Show the plan and its constraints before transferring data.",
)
@pass_context
def reshard_command(
    ctx: Context,
    mode: str,
    cluster: str,
    table: str,
    target_distributed: Optional[str],
    target_cluster: Optional[str],
    target_table: Optional[str],
    sharding_key: Optional[str],
    resumable: bool,
    from_shard: Optional[int],
    to_shard: Optional[int],
    partition_id: Optional[str],
    drain_shard: Optional[int],
    dry_run: bool,
) -> None:
    """Redistribute fixed history by row or move closed partitions between shards.

    With --mode partitions, keep the selected partitions closed to writes,
    mutations and administrative changes through recovery. For automatic balancing
    this applies to every candidate partition. Physical relocation can invalidate
    sharding-key pruning (optimize_skip_unused_shards). Distributed reads may
    see both copies between ATTACH and donor cleanup. The plan reports compressed
    bytes by shard and space required on the receivers.

    With --mode rows, history follows the destination's Distributed routing.

    Keep history, schemas and topology fixed. Use a new MergeTree or
    ReplicatedMergeTree target without TTL and stop all other
    writers, including materialized views. Drain pending inserts on every ingress
    node before starting, including external or offline nodes. The command checks
    the coordinator, reachable source nodes and all destination nodes.

    Shards commit independently and a failed copy can leave partial data.
    Run with visibility of all rows, policies, active queries and insert queues.
    Use the same chadmin host for retries. Each load creates a marker in the
    ClickHouse data directory under flags for the destination database and table
    name across all routes from this host. An interrupted or unverified load
    keeps its marker. Reconcile tagged queries, queues and stored rows before
    clearing it and retrying against an empty target.

    With --resumable, reserve local disk space for staging one partition on the
    receivers. Allow CREATE/DROP TABLE and ALTER REPLACE PARTITION there.
    Publication bypasses insert triggers and requires targets without dependents.
    Keep the source, route and exclusively owned target fixed through recovery.
    """
    if mode == "partitions":
        if any(
            (target_distributed, target_cluster, target_table, sharding_key, resumable)
        ):
            raise ValueError("Row routing options require --mode rows")
        plan = reshard_partitions(
            ctx,
            cluster,
            table,
            from_shard,
            to_shard,
            partition_id,
            drain_shard,
            dry_run,
        )
        print_response(ctx, plan, default_format="yaml")
    else:
        if any(
            value is not None
            for value in (from_shard, to_shard, partition_id, drain_shard)
        ):
            raise ValueError("Partition move options require --mode partitions")
        reshard_rows(
            ctx,
            cluster,
            table,
            target_distributed,
            dry_run,
            target_cluster,
            target_table,
            sharding_key,
            resumable,
        )


@table_group.command("get")
@argument("database_name", metavar="DATABASE")
@argument("table_name", metavar="TABLE")
@option(
    "--active",
    "--active-parts",
    "active_parts",
    is_flag=True,
    help="Account only active data parts.",
)
@pass_context
def get_command(
    ctx: Context,
    database_name: str,
    table_name: str,
    active_parts: str,
) -> None:
    """
    Get table.
    """
    table = get_table(ctx, database_name, table_name, active_parts=active_parts)
    print_response(
        ctx,
        table,
        default_format="yaml",
        field_formatters=FIELD_FORMATTERS,
    )


@table_group.command("list")
@option(
    "-d",
    "--database",
    "database_pattern",
    help="Filter in tables to output by the specified database name pattern."
    " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
)
@option(
    "--exclude-database",
    "exclude_database_pattern",
    help="Filter out tables to output by the specified database name pattern."
    " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
)
@option(
    "-t",
    "--table",
    "table_pattern",
    help="Filter in tables to output by the specified table name."
    " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
)
@option(
    "--exclude-table",
    "exclude_table_pattern",
    help="Filter out tables to output by the specified table name."
    " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
)
@option(
    "--engine",
    "engine_pattern",
    help="Filter in tables to output by the specified engine."
    " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
)
@option(
    "--exclude-engine",
    "exclude_engine_pattern",
    help="Filter out tables to output by the specified engine."
    " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
)
@option(
    "--read-only",
    "is_readonly",
    is_flag=True,
    help="Filter in tables in read-only state only.",
)
@option(
    "--active",
    "--active-parts",
    "active_parts",
    is_flag=True,
    help="Account only active data parts.",
)
@option(
    "--order-by",
    type=Choice(["size", "parts", "rows"]),
    help="Sorting order.",
)
@option(
    "-l",
    "--limit",
    type=int,
    default=1000,
    help="Limit the max number of objects in the output.",
)
@pass_context
def list_command(ctx: Context, **kwargs: Any) -> None:
    """
    List tables.
    """

    def _table_formatter(item: dict) -> OrderedDict:
        return OrderedDict(
            (
                ("database", item["database"]),
                ("name", item["name"]),
                ("disk_size", item["disk_size"]),
                ("partitions", item["partitions"]),
                ("parts", item["parts"]),
                ("rows", item["rows"]),
                ("metadata_mtime", item["metadata_modification_time"]),
                ("engine", item["engine"]),
            )
        )

    tables = list_tables(ctx, **kwargs)
    print_response(
        ctx,
        tables,
        default_format="table",
        table_formatter=_table_formatter,
        field_formatters=FIELD_FORMATTERS,
    )


@table_group.command("columns")
@argument("database_name", metavar="DATABASE")
@argument("table_name", metavar="TABLE")
@pass_context
def columns_command(ctx: Context, database_name: str, table_name: str) -> None:
    """
    Describe columns for table.
    """
    table_columns = list_table_columns(ctx, database_name, table_name)
    print_response(
        ctx,
        table_columns,
        default_format="table",
        field_formatters=FIELD_FORMATTERS,
    )


@table_group.command("delete")
@argument("database_name", metavar="DATABASE", required=False)
@argument("table_name", metavar="TABLE", required=False)
@constraint(If("database_name", then=require_all), ["table_name"])
@option_group(
    "Table selection options",
    option(
        "-a",
        "--all",
        "_all",
        is_flag=True,
        help="Filter in all tables.",
    ),
    option(
        "-d",
        "--database",
        "database_pattern",
        help="Filter in tables to delete by the specified database name pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "--exclude-database",
        "exclude_database_pattern",
        help="Filter out tables to delete by the specified database name pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "-t",
        "--table",
        "table_pattern",
        help="Filter in tables to delete by the specified table name pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "--exclude-table",
        "exclude_table_pattern",
        help="Filter out tables to delete by the specified table name pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "--engine",
        "engine_pattern",
        help="Filter in tables to delete by the specified engine pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "--exclude-engine",
        "exclude_engine_pattern",
        help="Filter out tables to delete by the specified engine pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "--read-only",
        "is_readonly",
        is_flag=True,
        help="Filter in tables in read-only state only.",
    ),
    constraint=If(
        AnySet("detached", "database_name", "table_name"),
        then=accept_none,
        else_=RequireAtLeast(1),
    ),
)
@option(
    "--cluster",
    "--on-cluster",
    "on_cluster",
    is_flag=True,
    help="Delete tables on all hosts of the cluster.",
)
@option(
    "--sync/--async",
    "sync_mode",
    default=True,
    help="Enable/Disable synchronous query execution.",
)
@option(
    "-n",
    "--dry-run",
    is_flag=True,
    default=False,
    help="Enable dry run mode and do not perform any modifying actions.",
)
@option(
    "--detached",
    is_flag=True,
    help="Delete detached tables (with nonreplicated engine).",
)
@constraint(
    If("detached", then=require_all), ["database_name", "table_name", "sync_mode"]
)
@constraint(If("detached", then=accept_none), ["on_cluster", "dry_run"])
@pass_context
def delete_command(
    ctx: Context,
    _all: bool,
    on_cluster: bool,
    sync_mode: bool,
    dry_run: bool,
    detached: bool,
    database_name: str,
    table_name: str,
    **kwargs: Any,
) -> None:
    """
    Delete one or several tables.
    """
    cluster = get_cluster_name(ctx) if on_cluster else None

    if detached:
        delete_detached_table(
            ctx,
            database_name=database_name,
            table_name=table_name,
        )
        return

    if database_name and table_name:
        tables = [get_table(ctx, database_name, table_name)]
    else:
        tables = list_tables(ctx, **kwargs)

    for table in tables:
        delete_table(
            ctx,
            database_name=table["database"],
            table_name=table["name"],
            cluster=cluster,
            sync_mode=sync_mode,
            echo=True,
            dry_run=dry_run,
        )


@table_group.command("recreate")
@argument("database_name", metavar="DATABASE", required=False)
@argument("table_name", metavar="TABLE", required=False)
@constraint(If("database_name", then=require_all), ["table_name"])
@option_group(
    "Table selection options",
    option(
        "-a",
        "--all",
        "_all",
        is_flag=True,
        help="Filter in all tables.",
    ),
    option(
        "-d",
        "--database",
        "database_pattern",
        help="Filter in tables to recreate by the specified database name pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "--exclude-database",
        "exclude_database_pattern",
        help="Filter out tables to recreate by the specified database name pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "-t",
        "--table",
        "table_pattern",
        help="Filter in tables to recreate by the specified table name pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "--exclude-table",
        "exclude_table_pattern",
        help="Filter out tables to recreate by the specified table name pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "--engine",
        "engine_pattern",
        help="Filter in tables to recreate by the specified engine pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "--exclude-engine",
        "exclude_engine_pattern",
        help="Filter out tables to recreate by the specified engine pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "--read-only",
        "is_readonly",
        is_flag=True,
        help="Filter in tables in read-only state only.",
    ),
    constraint=If(
        AnySet("database_name", "table_name"),
        then=accept_none,
        else_=RequireAtLeast(1),
    ),
)
@option(
    "-n",
    "--dry-run",
    is_flag=True,
    default=False,
    help="Enable dry run mode and do not perform any modifying actions.",
)
@pass_context
def recreate_command(
    ctx: Context,
    _all: bool,
    database_name: str,
    table_name: str,
    dry_run: bool,
    **kwargs: Any,
) -> None:
    """
    Recreate one or several tables.
    """
    if database_name and table_name:
        tables = [get_table(ctx, database_name, table_name)]
    else:
        tables = list_tables(ctx, **kwargs)

    for table in tables:
        delete_table(
            ctx,
            database_name=table["database"],
            table_name=table["name"],
            echo=True,
            dry_run=dry_run,
        )
        execute_query(
            ctx,
            table["create_table_query"],
            echo=True,
            format_=None,
            dry_run=dry_run,
        )


@table_group.command("detach")
@argument("database_name", metavar="DATABASE", required=False)
@argument("table_name", metavar="TABLE", required=False)
@constraint(If("database_name", then=require_all), ["table_name"])
@option_group(
    "Table selection options",
    option(
        "-a",
        "--all",
        "_all",
        is_flag=True,
        help="Filter in all tables.",
    ),
    option(
        "-d",
        "--database",
        "database_pattern",
        help="Filter in tables to detach by the specified database name pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "--exclude-database",
        "exclude_database_pattern",
        help="Filter out tables to detach by the specified database name pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "-t",
        "--table",
        "table_pattern",
        help="Filter in tables to detach by the specified table name pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "--exclude-table",
        "exclude_table_pattern",
        help="Filter out tables to detach by the specified table name pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "--engine",
        "engine_pattern",
        help="Filter in tables to detach by the specified engine pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "--exclude-engine",
        "exclude_engine_pattern",
        help="Filter out tables to detach by the specified engine pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "--read-only",
        "is_readonly",
        is_flag=True,
        help="Filter in tables in read-only state only.",
    ),
    constraint=If(
        AnySet("database_name", "table_name"),
        then=accept_none,
        else_=RequireAtLeast(1),
    ),
)
@option(
    "--cluster",
    "--on-cluster",
    "on_cluster",
    is_flag=True,
    help="Detach tables on all hosts of the cluster.",
)
@option(
    "-n",
    "--dry-run",
    is_flag=True,
    default=False,
    help="Enable dry run mode and do not perform any modifying actions.",
)
@pass_context
def detach_command(
    ctx: Context,
    _all: bool,
    database_name: str,
    table_name: str,
    on_cluster: bool,
    dry_run: bool,
    **kwargs: Any,
) -> None:
    """
    Detach one or several tables.
    """
    cluster = get_cluster_name(ctx) if on_cluster else None

    if database_name and table_name:
        tables = [get_table(ctx, database_name, table_name)]
    else:
        tables = list_tables(ctx, **kwargs)

    for table in tables:
        detach_table(
            ctx,
            database_name=table["database"],
            table_name=table["name"],
            cluster=cluster,
            echo=True,
            dry_run=dry_run,
        )


@table_group.command("reattach")
@argument("database_name", metavar="DATABASE", required=False)
@argument("table_name", metavar="TABLE", required=False)
@constraint(If("database_name", then=require_all), ["table_name"])
@option_group(
    "Table selection options",
    option(
        "-a",
        "--all",
        "_all",
        is_flag=True,
        help="Filter in all tables.",
    ),
    option(
        "-d",
        "--database",
        "database_pattern",
        help="Filter in tables to reattach by the specified database name pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "--exclude-database",
        "exclude_database_pattern",
        help="Filter out tables to reattach by the specified database name pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "-t",
        "--table",
        "table_pattern",
        help="Filter in tables to reattach by the specified table name pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "--exclude-table",
        "exclude_table_pattern",
        help="Filter out tables to reattach by the specified table name pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "--engine",
        "engine_pattern",
        help="Filter in tables to reattach by the specified engine pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "--exclude-engine",
        "exclude_engine_pattern",
        help="Filter out tables to reattach by the specified engine pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "--read-only",
        "is_readonly",
        is_flag=True,
        help="Filter in tables in read-only state only.",
    ),
    constraint=If(
        AnySet("database_name", "table_name"),
        then=accept_none,
        else_=RequireAtLeast(1),
    ),
)
@option(
    "--cluster",
    "--on-cluster",
    "on_cluster",
    is_flag=True,
    help="Reattach tables on all hosts of the cluster.",
)
@option(
    "-n",
    "--dry-run",
    is_flag=True,
    default=False,
    help="Enable dry run mode and do not perform any modifying actions.",
)
@pass_context
def reattach_command(
    ctx: Context,
    _all: bool,
    database_name: str,
    table_name: str,
    on_cluster: bool,
    dry_run: bool,
    **kwargs: Any,
) -> None:
    """
    Reattach one or several tables.
    """
    cluster = get_cluster_name(ctx) if on_cluster else None

    if database_name and table_name:
        tables = [get_table(ctx, database_name, table_name)]
    else:
        tables = list_tables(ctx, **kwargs)

    for table in tables:
        detach_table(
            ctx,
            database_name=table["database"],
            table_name=table["name"],
            cluster=cluster,
            echo=True,
            dry_run=dry_run,
        )
        attach_table(
            ctx,
            database_name=table["database"],
            table_name=table["name"],
            cluster=cluster,
            echo=True,
            dry_run=dry_run,
        )


@table_group.command("attach")
@argument("database_name", metavar="DATABASE")
@argument("table_name", metavar="TABLE")
@option(
    "--cluster",
    "--on-cluster",
    "on_cluster",
    is_flag=True,
    help="Reattach tables on all hosts of the cluster.",
)
@option(
    "-n",
    "--dry-run",
    is_flag=True,
    default=False,
    help="Enable dry run mode and do not perform any modifying actions.",
)
@pass_context
def attach_command(
    ctx: Context,
    database_name: str,
    table_name: str,
    on_cluster: bool,
    dry_run: bool,
) -> None:
    """
    Attach table.
    """
    cluster = get_cluster_name(ctx) if on_cluster else None
    attach_table(ctx, database_name, table_name, cluster=cluster, dry_run=dry_run)


@table_group.command("materialize-ttl")
@argument("database_name", metavar="DATABASE", required=False)
@argument("table_name", metavar="TABLE", required=False)
@constraint(If("database_name", then=require_all), ["table_name"])
@option_group(
    "Table selection options",
    option(
        "-a",
        "--all",
        "_all",
        is_flag=True,
        help="Filter in all tables.",
    ),
    option(
        "-d",
        "--database",
        "database_pattern",
        help="Filter in tables to materialize TTL by the specified database name pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "--exclude-database",
        "exclude_database_pattern",
        help="Filter out tables to materialize TTL by the specified database name pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "-t",
        "--table",
        "table_pattern",
        help="Filter in tables to materialize TTL by the specified table name pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "--exclude-table",
        "exclude_table_pattern",
        help="Filter out tables to materialize TTL by the specified table name pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "--engine",
        "engine_pattern",
        help="Filter in tables to materialize TTL by the specified engine pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "--exclude-engine",
        "exclude_engine_pattern",
        help="Filter out tables to materialize TTL by the specified engine pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "--read-only",
        "is_readonly",
        is_flag=True,
        help="Filter in tables in read-only state only.",
    ),
    constraint=If(
        AnySet("database_name", "table_name"),
        then=accept_none,
        else_=RequireAtLeast(1),
    ),
)
@option(
    "-n",
    "--dry-run",
    is_flag=True,
    default=False,
    help="Enable dry run mode and do not perform any modifying actions.",
)
@pass_context
def materialize_ttl_command(
    ctx: Context,
    _all: bool,
    database_name: str,
    table_name: str,
    dry_run: bool,
    **kwargs: Any,
) -> None:
    """
    Materialize TTL for one or several tables.
    """
    if database_name and table_name:
        tables = [get_table(ctx, database_name, table_name)]
    else:
        tables = list_tables(ctx, **kwargs)

    for table in tables:
        materialize_ttl(
            ctx,
            database_name=table["database"],
            table_name=table["name"],
            echo=True,
            dry_run=dry_run,
        )


@table_group.command("set-flag")
@argument("flag")
@option_group(
    "Table selection options",
    option(
        "-a",
        "--all",
        "_all",
        is_flag=True,
        help="Filter in all tables.",
    ),
    option(
        "-d",
        "--database",
        "database_pattern",
        help="Filter in tables to set the flag by the specified database name pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "--exclude-database",
        "exclude_database_pattern",
        help="Filter out tables to set the flag by the specified database name pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "-t",
        "--table",
        "table_pattern",
        help="Filter in tables to set the flag by the specified table name pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "--exclude-table",
        "exclude_table_pattern",
        help="Filter out tables to set the flag by the specified table name pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "--engine",
        "engine_pattern",
        help="Filter in tables to set the flag by the specified engine pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "--exclude-engine",
        "exclude_engine_pattern",
        help="Filter out tables to set the flag by the specified engine pattern."
        " The value can be either a pattern in the LIKE clause format or a comma-separated list of items to match.",
    ),
    option(
        "--read-only",
        "is_readonly",
        is_flag=True,
        help="Filter in tables in read-only state only.",
    ),
    constraint=RequireAtLeast(1),
)
@option(
    "-v",
    "--verbose",
    type=bool,
    is_flag=True,
    default=True,
    help="Show tables and flag paths.",
)
@pass_context
def set_flag_command(
    ctx: Context,
    _all: bool,
    flag: str,
    verbose: bool,
    **kwargs: Any,
) -> None:
    """
    Create a flag with the specified name inside the data directory of the table.
    """
    tables = list_tables(ctx, **kwargs)
    data_paths = [table["data_paths"][0] for table in tables]
    flag_paths = [os.path.join(data_path, flag) for data_path in data_paths]

    for flag_path in flag_paths:
        with open(flag_path, "a", encoding="utf-8") as _:
            pass

    if verbose:
        for table_, flag_path in zip(tables, flag_paths):
            logging.info("{}: {}", table_["name"], flag_path)


@table_group.command("change")
@option("-d", "--database", required=True)
@option("-t", "--table", help="Change uuid for particular table.")
@option(
    "-all", "--all", "_all", is_flag=True, help="Change uuid for all tables in database"
)
@constraint(require_one, ["table", "_all"])
@option_group(
    "Change table uuid options",
    option("-uuid", "--uuid", help="Set the table UUID explicitly"),
    option("-zk", "--zk", is_flag=True, help="Set uuid from table_shared_id node"),
    constraint(require_one, ["uuid", "zk"]),
    constraint(
        If(
            IsSet(
                "_all",
            ),
            then=RequireExactly(1),
        ),
        ["zk"],
    ),
)
@pass_context
def change_uuid_command(
    ctx: Context, database: str, table: str, uuid: str, zk: bool, _all: bool
) -> None:
    if _all:
        tables = get_tables_names_from_system_tables(ctx, database)
    else:
        tables = [table]

    logging.info("Tables for changing uuid: {}", tables)

    for table_name in tables:
        table_info = get_info_from_system_tables(ctx, database, table_name)

        logging.info("table_info={}", table_info)

        if zk:
            table_local_metadata_path = table_info["metadata_path"]
            if match_ch_version(ctx, "25.1"):
                table_local_metadata_path = (
                    f"{CLICKHOUSE_PATH}/{table_local_metadata_path}"
                )

            metadata = TableMetadataParser.parse(table_local_metadata_path)
            if not metadata.table_engine.is_table_engine_replicated():
                raise RuntimeError(
                    f"Table {table_name} is not replicated. Failed get uuid from table_shared_id node."
                )

            replica_path = metadata.effective_replica_path(
                get_clickhouse_config(ctx).default_replica_path
            )

            logging.debug(
                "Table {} is being changed table_shared_id {} by path {}",
                table_name,
                uuid,
                replica_path,
            )
            uuid = get_table_shared_id(ctx, replica_path)
            logging.debug(
                "Table {} contains table_shared_id {} by path {}",
                table_name,
                uuid,
                replica_path,
            )

        old_table_uuid = table_info["uuid"]
        table_local_metadata_path = table_info["metadata_path"]

        TableMetadataManager.change_uuid(
            ctx,
            database,
            table_name,
            engine=table_info["engine"],
            new_local_uuid=uuid,
            old_table_uuid=old_table_uuid,
            table_local_metadata_path=table_local_metadata_path,
            attached=True,
        )


@table_group.command("check-uuid-equal")
@option("-d", "--database", required=True)
@option("-a", "--all", "_all", is_flag=True, help="Check all tables in database.")
@option("-t", "--table")
@option(
    "--keep-going",
    is_flag=True,
    default=False,
    help="Keep going checking UUIDs despite on errors.",
)
@constraint(require_one, ["table", "_all"])
@pass_context
def check_uuid_equal(
    ctx: Context, database: str, _all: bool, table: str, keep_going: bool
) -> None:
    tables = []
    if _all:
        tables = get_tables_names_from_system_tables(ctx, database)
    else:
        tables = [table]

    for table_name in tables:
        uuids = get_table_uuids_from_cluster(ctx, database, table_name)
        logging.info("Table {} has uuid: {}", table_name, uuids)

        if len(uuids) > 1:
            msg = f"Table {table_name} has different uuid in cluster"
            if keep_going:
                logging.error(msg)
            else:
                raise RuntimeError(msg)


@table_group.command("check-schema-equal")
@option("-d", "--database", required=True)
@option("-a", "--all", "_all", is_flag=True, help="Check all tables in database.")
@option("-t", "--table")
@option(
    "--keep-going",
    is_flag=True,
    default=False,
    help="Keep going checking schemas despite on errors.",
)
@constraint(require_one, ["table", "_all"])
@pass_context
def check_schema_equal(
    ctx: Context, database: str, _all: bool, table: str, keep_going: bool
) -> None:
    """
    Check that table schemas are equal across the cluster.

    Uses unified schema comparison with colored diff output for differences.
    """
    tables = []
    if _all:
        tables = get_tables_names_from_system_tables(ctx, database)
    else:
        tables = [table]

    check_schema_equality_in_cluster(
        ctx, database, tables, colored_output=True, keep_going=keep_going
    )


@table_group.command("check")
@option("-d", "--database", default=None)
@option("-a", "--all", "_all", is_flag=True, help="Check all tables in database.")
@option("-t", "--table", default=None)
@option(
    "--dry-run",
    is_flag=True,
    default=False,
    help="Dry run.",
)
@constraint(require_one, ["database", "_all"])
@pass_context
def check_table_command(
    ctx: Context,
    database: Optional[str],
    table: Optional[str],
    _all: bool,
    dry_run: bool,
) -> None:
    result: List[Dict[str, Any]] = []
    for row in list_tables(
        ctx, database_name=database, table_name=table, engine_pattern="%MergeTree%"
    ):
        database = row["database"]
        table = row["name"]
        result.append(
            {
                "table": f"{database}.{table}",
                "result": check_table(ctx, database, table, False, dry_run),
            }
        )

    print_response(ctx, result, default_format="table")


@table_group.command("schema-diff")
@argument("source1", metavar="SOURCE1")
@argument("source2", metavar="SOURCE2")
@option(
    "--format",
    "diff_format",
    type=Choice(["unified", "side-by-side", "normal"]),
    default="unified",
    help="Diff output format: unified (default, like diff -u), "
    "side-by-side (like diff -y), or normal.",
)
@option(
    "--no-color",
    is_flag=True,
    help="Disable colored output.",
)
@option(
    "--normalize/--no-normalize",
    default=True,
    help="Normalize schemas before comparison "
    "(remove ReplicatedMergeTree params, extra whitespace).",
)
@option(
    "--ignore-engine",
    is_flag=True,
    help="Ignore table engine differences when comparing schemas.",
)
@option(
    "--ignore-uuid",
    is_flag=True,
    help="Ignore UUID differences when comparing schemas.",
)
@option(
    "--context-lines",
    type=int,
    default=3,
    help="Number of context lines for unified diff (default: 3).",
)
@pass_context
def schema_diff_command(
    ctx: Context,
    source1: str,
    source2: str,
    diff_format: str,
    no_color: bool,
    normalize: bool,
    ignore_engine: bool,
    ignore_uuid: bool,
    context_lines: int,
) -> None:
    """
    Compare schemas of two tables from different sources.

    SOURCE can be one of:

    - database.table          - ClickHouse table
    - /path/to/file.sql       - File with CREATE TABLE statement

    Examples:

    # Compare two tables in ClickHouse
    chadmin table schema-diff db1.table1 db2.table2

    # Compare table with file
    chadmin table schema-diff db1.table1 /tmp/table_schema.sql

    # Compare two files
    chadmin table schema-diff /tmp/schema1.sql /tmp/schema2.sql

    # Side-by-side format
    chadmin table schema-diff db1.table1 db2.table2 --format side-by-side

    # Without colors
    chadmin table schema-diff db1.table1 db2.table2 --no-color
    """

    colored_output = not no_color and sys.stdout.isatty()

    diff_output = compare_schemas(
        ctx=ctx,
        source1=source1,
        source2=source2,
        diff_format=diff_format,
        colored_output=colored_output,
        normalize=normalize,
        context_lines=context_lines,
        ignore_engine=ignore_engine,
        ignore_uuid=ignore_uuid,
    )
    print(diff_output)
