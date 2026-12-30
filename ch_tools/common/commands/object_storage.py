import os
import re
import subprocess
import tarfile
import uuid
from collections import defaultdict
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import Any, Callable, Dict, Generator, Iterator, List, Optional, Tuple

from click import Context
from humanfriendly import format_size

from ch_tools.chadmin.internal.object_storage import cleanup_s3_object_storage
from ch_tools.chadmin.internal.object_storage.obj_list_item import ObjListItem
from ch_tools.chadmin.internal.object_storage.s3_cleanup_stats import (
    ResultStat,
    StatisticsPeriod,
)
from ch_tools.chadmin.internal.object_storage.s3_iterator import (
    s3_object_storage_iterator,
)
from ch_tools.chadmin.internal.object_storage.s3_object_metadata import (
    S3ObjectLocalInfo,
    S3ObjectLocalMetaData,
    get_object_storage_key,
)
from ch_tools.chadmin.internal.process import kill_process
from ch_tools.chadmin.internal.system import match_ch_backup_version, match_ch_version
from ch_tools.chadmin.internal.table import (
    delete_table,
    get_table,
    table_exists,
)
from ch_tools.chadmin.internal.utils import (
    DATETIME_FORMAT,
    RaisingThread,
    Scope,
    assert_equal_table_schema_on_cluster,
    check_replicas_availability,
    chunked,
    execute_query,
    execute_query_on_shard,
    get_table_function_for_scope,
)
from ch_tools.chadmin.internal.zookeeper import (
    delete_recursive,
    format_path,
    get_children,
    has_zk,
    zk_client,
)
from ch_tools.common import logging
from ch_tools.common.backup import get_backups, get_missing_chs3_backups
from ch_tools.common.clickhouse.client.clickhouse_client import (
    ClickhouseClient,
    clickhouse_client,
)
from ch_tools.common.clickhouse.client.error import ClickhouseError
from ch_tools.common.clickhouse.client.parameters import table_ref_parameters
from ch_tools.common.clickhouse.client.query import Query
from ch_tools.common.clickhouse.client.query_output_format import OutputFormat
from ch_tools.common.clickhouse.client.sql import TableRef, quote_string
from ch_tools.common.clickhouse.config.storage_configuration import S3DiskConfiguration
from ch_tools.common.clickhouse.replicas import (
    check_cluster_for_decommissioned_hosts,
    shard_has_decommissioned_hosts,
)

# Batch size for inserts in a listing table
# Set not very big value due to default ClickHouse 'http_max_field_value_size' settings value 128Kb
# TODO: streaming upload in POST body while INSERT
INSERT_BATCH_SIZE = 500
# The guard interval is used for S3 objects for which metadata is not found.
# And for metadata for which object is not found in S3.
# These objects are not counted if their last modified time fall in the interval from the moment of starting analyzing.
DEFAULT_GUARD_INTERVAL = "24h"
# Batch size for reading from orphaned objects table
# corresponds to chunk size in s3_cleanup
KEYS_BATCH_SIZE = 1000
REMOTE_DATA_PATHS_TABLE = "system.remote_data_paths"


# Patterns for identifying unique service tables (with UUID and timestamp)
UNIQUE_TABLE_UUID_PATTERN = (
    r"[a-f0-9]{8}_[a-f0-9]{4}_[a-f0-9]{4}_[a-f0-9]{4}_[a-f0-9]{12}"
)
UNIQUE_TABLE_TIMESTAMP_PATTERN = r"\d{8}_\d{6}"
UNIQUE_TABLE_SUFFIX_PATTERN = (
    f"_{UNIQUE_TABLE_UUID_PATTERN}_({UNIQUE_TABLE_TIMESTAMP_PATTERN})"
)
# Precompiled regex patterns for better performance
UNIQUE_TABLE_SUFFIX_REGEX = re.compile(UNIQUE_TABLE_SUFFIX_PATTERN)
# Timestamp format for parsing table timestamps
TIMESTAMP_FORMAT = "%Y%m%d_%H%M%S"
# Can be used to check if schema is changed and table needs to be recreated forcefully
REMOTE_BLOBS_COLUMNS = "last_modified DateTime, obj_path String, obj_size UInt64"
UNKNOWN_REPLICAS_NAME = "unknown_replicas"


class State(str, Enum):
    """
    Possible states for blobls.
    """

    ACTIVE = "active"
    UNIQUE_FROZEN = "unique_frozen"
    UNIQUE_DETACHED = "unique_detached"
    ORPHANED = "orphaned"


class LocalState(str, Enum):
    """
    Possible directories for s3 parts.
    """

    ACTIVE = "active"
    SHADOW = "shadow"
    DETACHED = "detached"


class FractionMode(str, Enum):
    """Size used as the base for the cleanup fraction limit."""

    OF_LISTING = "OF_LISTING"
    OF_ORPHANED = "OF_ORPHANED"


def clean(
    ctx: Context,
    object_name_prefix: str,
    from_time: Optional[timedelta],
    to_time: timedelta,
    dry_run: bool,
    keep_paths: bool,
    use_saved_list: bool,
    verify_paths_regex: Optional[str] = None,
    max_size_to_delete_bytes: int = 0,
    max_size_to_delete_fraction: float = 1.0,
    ignore_missing_cloud_storage_backups: bool = False,
    stat_partitioning: StatisticsPeriod = StatisticsPeriod.ALL,
    fraction_mode: FractionMode = FractionMode.OF_LISTING,
) -> ResultStat:
    """
    Clean orphaned S3 objects.
    """
    disk_conf: S3DiskConfiguration = ctx.obj["disk_configuration"]
    config = ctx.obj["config"]["object_storage"]["space_usage"]
    ch_client = clickhouse_client(ctx)

    _cleanup_old_service_tables_and_queries(ctx)

    result_stat = ResultStat(stat_partitioning)

    if dry_run:
        logging.info("Counting orphaned objects...")
    else:
        logging.info("Deleting orphaned objects...")

    with _get_blobs_tables(
        ctx,
        object_name_prefix,
        from_time,
        to_time,
        unique_name=not keep_paths,
        keep_table=keep_paths,
        use_saved=use_saved_list,
        ignore_missing_cloud_storage_backups=ignore_missing_cloud_storage_backups,
    ) as (remote_blobs_table, local_blobs_table, orphaned_blobs_table):
        from_time_cond, to_time_cond = _prepare_orphaned_objects_query_cond(
            from_time, to_time
        )

        timeout = config["antijoin_timeout"]
        query_settings = {"receive_timeout": timeout, "max_execution_time": 0}
        orphaned_objects_iterator = _object_list_generator(
            ctx,
            orphaned_blobs_table,
            from_time_cond,
            to_time_cond,
            query_settings,
            timeout,
        )
        orphaned_objects_count, orphaned_objects_size = _orphaned_objects_stat(
            ctx,
            orphaned_blobs_table,
            from_time_cond,
            to_time_cond,
            query_settings,
            timeout,
        )
        listing_size_in_bucket = int(
            ch_client.query_json_data_first_row(
                query="SELECT sum(obj_size) FROM {db:Identifier}.{tbl:Identifier}",
                parameters=table_ref_parameters(remote_blobs_table),
                compact=True,
            )[0]
        )

        # Safety checks
        if ctx.obj["config"]["object_storage"]["clean"]["verify"]:
            _sanity_check_before_cleanup(
                ctx,
                orphaned_objects_iterator,
                ch_client,
                listing_size_in_bucket,
                orphaned_blobs_table,
                verify_paths_regex,
                dry_run,
            )

        fraction_base_size = (
            orphaned_objects_size
            if fraction_mode == FractionMode.OF_ORPHANED
            else listing_size_in_bucket
        )
        result_stat = _cleanup_orphaned_objects(
            orphaned_objects_iterator,
            disk_conf,
            fraction_base_size,
            max_size_to_delete_bytes,
            max_size_to_delete_fraction,
            stat_partitioning,
            orphaned_objects_count,
            orphaned_objects_size,
            dry_run,
        )

    return result_stat


def collect_object_storage_info(
    ctx: Context,
    object_name_prefix: str,
    from_time: Optional[timedelta],
    to_time: timedelta,
    use_saved: bool = False,
) -> None:
    """
    Collects object storage usage information.
    Uses temporary unique tables for all blob tables with automatic deletion.
    """
    _cleanup_old_service_tables_and_queries(ctx)

    with _get_blobs_tables(
        ctx,
        object_name_prefix,
        from_time,
        to_time,
        unique_name=False,
        keep_table=True,
        use_saved=use_saved,
    ) as (remote_blobs_table, local_blobs_table, orphaned_blobs_table):
        _collect_space_usage(ctx, local_blobs_table, orphaned_blobs_table)


def get_object_storage_space_usage(
    ctx: Context,
    cluster_name: str,
    scope: Scope,
) -> dict:
    disk_conf: S3DiskConfiguration = ctx.obj["disk_configuration"]
    config = ctx.obj["config"]["object_storage"]["space_usage"]

    database = config["database"]
    table = f"{config['space_usage_table_prefix']}{disk_conf.name}"

    if scope == Scope.CLUSTER:
        check_cluster_for_decommissioned_hosts(ctx, cluster_name)
        assert_equal_table_schema_on_cluster(ctx, database, table, cluster_name)
        space_usage_table = f"cluster({quote_string(cluster_name)}, {quote_string(database)}, {quote_string(table)})"
    else:
        # One local replica suffices for shard scope.
        space_usage_table = TableRef(database, table).sql

    parts_usage_query = Query(
        f"SELECT toString(replica) replicas, state, size FROM {space_usage_table} ORDER BY replica, state SETTINGS skip_unavailable_shards=0"
    )

    query_result = execute_query(
        ctx,
        parts_usage_query,
        format_="JSON",
    )["data"]

    result: dict[str, dict[str, int]] = defaultdict(dict)
    for row in query_result:
        usage = result[row["replicas"]]
        usage[row["state"]] = usage.get(row["state"], 0) + int(row["size"])

    result["total"] = defaultdict(int)
    for replica in result:
        if replica == "total":
            continue
        for state in result[replica]:
            result["total"][state] += result[replica][state]

    # Single replicas first, special keys last
    # (special, replica count, replica name)
    def sort_key(item: tuple[str, dict]) -> tuple[int, int, str]:
        key = item[0]
        if key in ("total", f"['{UNKNOWN_REPLICAS_NAME}']"):
            return (1, 0, key)
        replica_count = key.count("','") + 1 if key.startswith("[") else 0
        return (0, replica_count, key)

    sorted_result = dict(sorted(result.items(), key=sort_key))
    return sorted_result


def _calculate_size_limits(
    fraction_base_size: int,
    max_size_to_delete_bytes: int,
    max_size_to_delete_fraction: float,
) -> int:
    """
    Calculates the maximum size of objects to delete.
    """
    max_size_to_delete = int(fraction_base_size * max_size_to_delete_fraction)
    if max_size_to_delete_bytes:
        max_size_to_delete = min(max_size_to_delete, max_size_to_delete_bytes)
    return max_size_to_delete


def _process_objects_batch(
    objects: List[ObjListItem],
    max_size_to_delete: int,
    result_stat: ResultStat,
) -> Tuple[List[ObjListItem], bool]:
    """
    Processes a batch of objects, fitting them to size constraints.
    Returns (processed_objects, is_last_batch).
    """
    batch_size = sum(obj.size for obj in objects)
    is_last_batch = False

    if result_stat.total["deleted_size"] + batch_size > max_size_to_delete:
        # To fit into the size restriction: sort all objects by size
        # And remove elements from the end
        is_last_batch = True
        objects = sorted(objects, key=lambda obj: obj.size)
        while result_stat.total["deleted_size"] + batch_size > max_size_to_delete:
            batch_size -= objects[-1].size
            objects.pop()

    return objects, is_last_batch


def _cleanup_orphaned_objects(
    orphaned_objects_iterator: Callable,
    disk_conf: S3DiskConfiguration,
    fraction_base_size: int,
    max_size_to_delete_bytes: int,
    max_size_to_delete_fraction: float,
    stat_partitioning: StatisticsPeriod,
    orphaned_objects_count: int,
    orphaned_objects_size: int,
    dry_run: bool,
) -> ResultStat:
    """
    Performs the main logic for cleaning up orphaned objects.
    """
    result_stat = ResultStat(stat_partitioning)
    result_stat.update_total(orphaned_objects_count, orphaned_objects_size)

    max_size_to_delete = _calculate_size_limits(
        fraction_base_size, max_size_to_delete_bytes, max_size_to_delete_fraction
    )

    for objects in chunked(orphaned_objects_iterator(), KEYS_BATCH_SIZE):
        objects, is_last_batch = _process_objects_batch(
            objects, max_size_to_delete, result_stat
        )

        cleanup_s3_object_storage(disk_conf, iter(objects), result_stat, dry_run)

        if is_last_batch:
            break

    deleted_count = result_stat.total["deleted_count"]
    deleted_size = format_size(result_stat.total["deleted_size"], binary=True)
    total_count = result_stat.total["total_count"]
    total_size = format_size(result_stat.total["total_size"], binary=True)
    logging.info(
        f"{'Would delete' if dry_run else 'Deleted'} {deleted_count} / {total_count} objects with size {deleted_size} / {total_size} from bucket [{disk_conf.bucket_name}]",
    )

    return result_stat


def _cleanup_old_service_tables_and_queries(ctx: Context) -> None:
    """
    Remove old service tables (local_blobs, orphaned_blobs, remote_blobs) that have unique names
    (contain UUID and timestamp) and are older than configured retention period.
    This helps prevent accumulation of temporary tables from previous runs.
    Some insert queries may be stuck and they should be killed here.
    """
    if not check_replicas_availability(ctx):
        raise RuntimeError("Not all active replicas are available")
    config = ctx.obj["config"]["object_storage"]["space_usage"]
    disk_conf: S3DiskConfiguration = ctx.obj["disk_configuration"]

    retention_days = config["service_tables_retention_days"]
    retention_threshold = datetime.now(timezone.utc) - timedelta(days=retention_days)

    table_prefixes = [
        config["local_blobs_table_prefix"],
        config["orphaned_blobs_table_prefix"],
        config["remote_blobs_table_prefix"],
    ]

    database = config["database"]

    for table_prefix in table_prefixes:
        try:
            base_name = f"{table_prefix}{disk_conf.name}"
            tables = execute_query(
                ctx,
                "SELECT name FROM system.tables WHERE database = {db:String} AND startsWith(name, {prefix:String})",
                parameters={"db": database, "prefix": base_name},
                format_="JSON",
            )["data"]
            for table_info in tables:
                table_name = table_info["name"]
                match = UNIQUE_TABLE_SUFFIX_REGEX.fullmatch(table_name, len(base_name))
                if not match:
                    continue

                try:
                    kill_process(
                        ctx,
                        insert_target=TableRef(database, table_name),
                        query_kind="Insert",
                        user=clickhouse_client(ctx).user,
                        ignore_no_match=True,
                    )
                except ClickhouseError as exc:
                    if exc.code != 785:  # NOTHING_TO_KILL
                        raise

                timestamp = datetime.strptime(match.group(1), TIMESTAMP_FORMAT)
                if timestamp.replace(tzinfo=timezone.utc) < retention_threshold:
                    logging.info(f"Removing old service table: {database}.{table_name}")
                    delete_table(
                        ctx,
                        database,
                        table_name,
                        shard=table_prefix == config["remote_blobs_table_prefix"],
                    )
        except:
            logging.exception(f"Error cleaning up old {table_prefix} tables:")
            raise


def _get_table_name(
    ctx: Context, table_prefix: str, unique_name: bool = False
) -> TableRef:
    """
    Generates table name with UUID+timestamp if unique_name=True.
    """
    disk_conf: S3DiskConfiguration = ctx.obj["disk_configuration"]
    config = ctx.obj["config"]["object_storage"]["space_usage"]

    base_name = f"{table_prefix}{disk_conf.name}"

    if not unique_name:
        return TableRef(config["database"], base_name)

    table_uuid = str(uuid.uuid4()).replace("-", "_")
    timestamp = datetime.now(timezone.utc).strftime(TIMESTAMP_FORMAT)
    return TableRef(config["database"], f"{base_name}_{table_uuid}_{timestamp}")


def _get_insert_select_query_settings(timeout: int) -> Dict[str, Any]:
    if timeout <= 0:
        raise ValueError("antijoin_timeout must be positive")

    return {
        "receive_timeout": timeout,
        # Leave time for cancellation and the error response before the HTTP timeout.
        "max_execution_time": timeout * 0.99,
    }


@contextmanager
def _get_blobs_tables(
    ctx: Context,
    object_name_prefix: str,
    from_time: Optional[timedelta],
    to_time: timedelta,
    unique_name: bool = False,
    keep_table: bool = True,
    use_saved: bool = False,
    ignore_missing_cloud_storage_backups: bool = False,
) -> Generator[Tuple[TableRef, TableRef, TableRef], None, None]:
    """
    Returns tuple: (remote_blobs_table, local_blobs_table, orphaned_blobs_table)
    Manages cloud storage backups automatically.
    """
    with (
        _remote_blobs_table(
            ctx,
            object_name_prefix,
            from_time,
            to_time,
            unique_name=unique_name,
            keep_table=keep_table,
            use_saved=use_saved,
        ) as remote_blobs_table,
        _local_blobs_table(
            ctx,
            ignore_missing_cloud_storage_backups=ignore_missing_cloud_storage_backups,
        ) as local_blobs_table,
        _orphaned_blobs_table(
            ctx, local_blobs_table, remote_blobs_table
        ) as orphaned_blobs_table,
    ):
        yield remote_blobs_table, local_blobs_table, orphaned_blobs_table


@contextmanager
def _local_blobs_table(
    ctx: Context,
    unique_name: bool = True,
    keep_table: bool = True,
    use_saved: bool = False,
    ignore_missing_cloud_storage_backups: bool = False,
) -> Generator[TableRef, None, None]:
    """
    Context manager for creating and managing the local_blobs table.
    """
    config = ctx.obj["config"]["object_storage"]["space_usage"]
    disk_conf: S3DiskConfiguration = ctx.obj["disk_configuration"]

    local_blobs_table = _get_table_name(
        ctx, config["local_blobs_table_prefix"], unique_name
    )

    try:
        if use_saved:
            table_name_only = local_blobs_table.table
            if not table_exists(ctx, config["database"], table_name_only):
                raise RuntimeError(
                    f"Can't use saved {local_blobs_table.display} because it does not exist"
                )
        else:
            _create_local_blobs_table(
                ctx,
                local_blobs_table,
                config["storage_policy"],
                drop_existing_table=True,
            )

            remote_data_paths_table = get_table_function_for_scope(
                ctx, REMOTE_DATA_PATHS_TABLE, Scope.SHARD, cluster_name=None
            )

            local_blobs_query = _get_fill_local_blobs_table_query()

            timeout = config["antijoin_timeout"]
            query_settings = _get_insert_select_query_settings(timeout)
            execute_query(
                ctx,
                local_blobs_query,
                remote_data_paths_table=remote_data_paths_table,
                parameters=table_ref_parameters(local_blobs_table),
                disk_name=disk_conf.name,
                timeout=timeout,
                settings=query_settings,
            )

            if not ignore_missing_cloud_storage_backups:
                _insert_missing_s3_backups_blobs(ctx, local_blobs_table, disk_conf)

        yield local_blobs_table
    finally:
        if not keep_table:
            delete_table(ctx, local_blobs_table.database, local_blobs_table.table)


def _insert_missing_s3_backups_blobs(
    ctx: Context,
    local_blobs_table: TableRef,
    disk_conf: S3DiskConfiguration,
) -> None:
    """
    Download cloud storage metadata for missing backups and put it to local_blobs_table.
    """

    def _insert_blobs_from_tar(pipe_path: str) -> None:
        def _generate_blobs_from_tar_files() -> Iterator[S3ObjectLocalInfo]:
            with open(pipe_path, "rb") as pipe:
                with tarfile.open(fileobj=pipe, mode="r|*") as tar:
                    for member in tar:
                        # Old backups may have revision.txt file in tar, it should not be parsed
                        # frozen_metadata.txt should not be uploaded to backup, ignore it just in case
                        if member.name.endswith("revision.txt") or member.name.endswith(
                            "frozen_metadata.txt"
                        ):
                            continue
                        file = tar.extractfile(member)
                        if file:
                            data = file.read().decode("utf-8")
                            yield from S3ObjectLocalMetaData.from_string(data).objects

        total_blobs = 0
        for metadata_list in chunked(
            _generate_blobs_from_tar_files(), INSERT_BATCH_SIZE
        ):
            total_blobs += len(metadata_list)
            _insert_local_blobs_batch(
                ctx,
                metadata_list,
                local_blobs_table,
                UNKNOWN_REPLICAS_NAME,
                LocalState.SHADOW,
                disk_conf,
            )

        logging.info(f"Inserted {total_blobs} blobs from missing backups")

    if not match_ch_backup_version("2.664.124298363"):
        logging.warning(
            "Skip downloading missing backups. Reason: Download metadata command is available since ch-backup 2.664.124298363"
        )
        return

    missing_backups = get_missing_chs3_backups(disk_conf.name)

    for backup in missing_backups:
        logging.info(
            f"Downloading cloud storage metadata from missing backup '{backup}'"
        )

        config = ctx.obj["config"]["object_storage"]["space_usage"][
            "download_missing_cloud_storage_backups"
        ]
        pipe_path = config["named_pipe_path"]
        timeout = config["timeout"]
        if os.path.exists(pipe_path):
            raise RuntimeError(f"Pipe at {pipe_path} already exists")

        with _missing_backups_named_pipe(pipe_path):
            parse_thread = RaisingThread(
                target=_insert_blobs_from_tar, args=(pipe_path,), daemon=True
            )
            parse_thread.start()

            # ch-backup may fail before opening the pipe and leave the parser
            # blocked in open(..., "rb"). Keep a writer open so that closing it
            # after ch-backup exits always delivers EOF to the parser.
            with open(pipe_path, "wb"):
                cmd = [
                    "ch-backup",
                    "get-cloud-storage-metadata",
                    "--disk",
                    disk_conf.name,
                    "--local-path",
                    pipe_path,
                    backup,
                ]
                proc = subprocess.Popen(
                    cmd,
                    shell=False,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                )
                _, stderr = proc.communicate(timeout=timeout)

            parse_error = None
            try:
                parse_thread.join(timeout)
            except Exception as error:
                parse_error = error

            if parse_thread.is_alive():
                raise RuntimeError(
                    "Downloading cloud storage metadata command has failed: Timeout exceeded, metadata reading thread is probably locked"
                )

            if proc.returncode:
                backup_in_created_state = any(
                    item["name"] == backup and item["state"] == "created"
                    for item in get_backups()
                )
                if not backup_in_created_state:
                    logging.warning(
                        f"Skipping cloud storage metadata from backup '{backup}': "
                        "backup is no longer in CREATED state"
                    )
                    continue

                raise RuntimeError(
                    f"Downloading cloud storage metadata command has failed: retcode {proc.returncode}, stderr: {stderr.decode('utf-8', errors='replace')}"
                )

            if parse_error:
                raise RuntimeError(
                    f"Error from parsing cloud storage metadata thread: {parse_error}"
                ) from parse_error


@contextmanager
def _missing_backups_named_pipe(
    pipe_path: str,
) -> Generator[None, None, None]:
    """
    Context manager for creating and managing the named pipe to read missing backups from ch-backup.
    """
    os.mkfifo(pipe_path)
    # mkfifo with mode parameter doesn't work correctly
    os.chmod(pipe_path, 0o666)
    try:
        yield
    finally:
        os.remove(pipe_path)


@contextmanager
def _orphaned_blobs_table(
    ctx: Context,
    local_blobs_table: TableRef,
    remote_blobs_table: TableRef,
    unique_name: bool = True,
    keep_table: bool = True,
    use_saved: bool = False,
) -> Generator[TableRef, None, None]:
    """
    Context manager for creating and managing the orphaned_blobs table.
    """
    config = ctx.obj["config"]["object_storage"]["space_usage"]

    orphaned_blobs_table = _get_table_name(
        ctx, config["orphaned_blobs_table_prefix"], unique_name
    )

    try:
        if use_saved:
            table_name_only = orphaned_blobs_table.table
            if not table_exists(ctx, config["database"], table_name_only):
                raise RuntimeError(
                    f"Can't use saved {orphaned_blobs_table.display} because it does not exist"
                )
        else:
            _create_orphaned_blobs_table(
                ctx,
                orphaned_blobs_table,
                config["storage_policy"],
                drop_existing_table=True,
            )

            _collect_orphaned_blobs(
                ctx, local_blobs_table, orphaned_blobs_table, remote_blobs_table
            )

        yield orphaned_blobs_table
    finally:
        if not keep_table:
            delete_table(ctx, orphaned_blobs_table.database, orphaned_blobs_table.table)


@contextmanager
def _remote_blobs_table(
    ctx: Context,
    object_name_prefix: str,
    from_time: Optional[timedelta],
    to_time: timedelta,
    unique_name: bool = False,
    keep_table: bool = True,
    use_saved: bool = False,
) -> Generator[TableRef, None, None]:
    """
    Context manager for creating and managing the remote_blobs table.
    """
    config = ctx.obj["config"]["object_storage"]["space_usage"]

    remote_blobs_table = _get_table_name(
        ctx, config["remote_blobs_table_prefix"], unique_name
    )

    recreate_table = not use_saved

    try:
        if use_saved:
            table_name_only = remote_blobs_table.table
            if not table_exists(ctx, config["database"], table_name_only):
                raise RuntimeError(
                    f"Can't use saved {remote_blobs_table.display} because it does not exist"
                )

            table_create_statement = get_table(
                ctx, config["database"], table_name_only
            )["create_table_query"]
            if not _check_schema_mismatch_for_remote_blobs(table_create_statement):
                logging.warning(
                    f"Existing table {remote_blobs_table.display} has outdated schema, will recreate it"
                )
                recreate_table = True

        if recreate_table:
            _create_remote_blobs_table(
                ctx,
                remote_blobs_table,
                config["zk_path_prefix"],
                config["storage_policy"],
                replicated=has_zk()
                and not unique_name,  # Table with unique name is supposed to be temporary and should not be replicated
                drop_existing_table=True,
            )
            _collect_remote_blobs(
                ctx, from_time, to_time, object_name_prefix, remote_blobs_table
            )

        yield remote_blobs_table
    finally:
        if not keep_table:
            delete_table(
                ctx, remote_blobs_table.database, remote_blobs_table.table, shard=True
            )


def _collect_orphaned_blobs(
    ctx: Context,
    local_blobs_table: TableRef,
    orphaned_blobs_table: TableRef,
    remote_blobs_table: TableRef,
) -> None:
    config = ctx.obj["config"]["object_storage"]["space_usage"]

    antijoin_query = Query(
        """
        INSERT INTO {dst_db:Identifier}.{dst_tbl:Identifier}
            SELECT last_modified, obj_path, obj_size FROM {remote_db:Identifier}.{remote_tbl:Identifier} AS object_storage
            LEFT ANTI JOIN {local_db:Identifier}.{local_tbl:Identifier} AS object_table
            ON object_table.obj_path = object_storage.obj_path
        """,
    )
    logging.info("Antijoin query: {}", str(antijoin_query))

    timeout = config["antijoin_timeout"]
    query_settings = _get_insert_select_query_settings(timeout)
    execute_query(
        ctx,
        antijoin_query,
        parameters={
            **table_ref_parameters(orphaned_blobs_table, "dst_"),
            **table_ref_parameters(remote_blobs_table, "remote_"),
            **table_ref_parameters(local_blobs_table, "local_"),
        },
        timeout=timeout,
        settings=query_settings,
    )


def _collect_space_usage(
    ctx: Context,
    local_blobs_table: TableRef,
    orphaned_blobs_table: TableRef,
) -> None:
    disk_conf: S3DiskConfiguration = ctx.obj["disk_configuration"]
    config = ctx.obj["config"]["object_storage"]["space_usage"]
    space_usage_table = TableRef(
        config["database"], f"{config['space_usage_table_prefix']}{disk_conf.name}"
    )
    space_usage_table_new = TableRef(
        space_usage_table.database, space_usage_table.table + "_new"
    )

    # This table will store the actual space usage data after the query
    _create_space_usage_table(
        ctx,
        space_usage_table_name=space_usage_table_new,
        replica_zk_prefix=config["zk_path_prefix"],
        storage_policy=config["storage_policy"],
        drop_existing_table=True,
    )
    # This table should always exist and store data from the previous run
    _create_space_usage_table(
        ctx,
        space_usage_table_name=space_usage_table,
        replica_zk_prefix=config["zk_path_prefix"],
        storage_policy=config["storage_policy"],
        drop_existing_table=False,
    )

    space_usage_queries = _get_fill_space_usage_query(ctx)

    # TODO: should probably use different setting for timeout
    timeout = config["antijoin_timeout"]
    query_settings = _get_insert_select_query_settings(timeout)
    for query in space_usage_queries:
        execute_query(
            ctx,
            query,
            parameters={
                **table_ref_parameters(local_blobs_table, "local_"),
                **table_ref_parameters(orphaned_blobs_table, "orphaned_"),
                **table_ref_parameters(space_usage_table_new, "dst_"),
            },
            timeout=timeout,
            settings=query_settings,
        )

    settings = " SETTINGS alter_sync=1" if shard_has_decommissioned_hosts(ctx) else ""
    execute_query(
        ctx,
        f"TRUNCATE TABLE {{db:Identifier}}.{{tbl:Identifier}} SYNC{settings}",
        parameters=table_ref_parameters(space_usage_table),
        format_=None,
    )
    execute_query(
        ctx,
        "INSERT INTO {db:Identifier}.{tbl:Identifier} SELECT * FROM {src_db:Identifier}.{src_tbl:Identifier}",
        parameters={
            **table_ref_parameters(space_usage_table),
            **table_ref_parameters(space_usage_table_new, "src_"),
        },
        timeout=timeout,
        settings=query_settings,
    )
    delete_table(
        ctx, space_usage_table_new.database, space_usage_table_new.table, shard=True
    )


def _object_list_generator(
    ctx: Context,
    table_name: TableRef,
    from_time_cond: Optional[str],
    to_time_cond: Optional[str],
    query_settings: Dict[str, Any],
    timeout: Optional[int] = None,
) -> Callable:
    query = """
        SELECT * FROM {db:Identifier}.{tbl:Identifier}
        WHERE 1
        {%- if from_time_cond %}
            AND last_modified >= toDateTime({{ from_time_cond|bind }})
        {%- endif %}
        {%- if to_time_cond %}
            AND last_modified <= toDateTime({{ to_time_cond|bind }})
        {%- endif %}
        ORDER BY last_modified
        """

    def obj_list_iterator() -> Iterator[ObjListItem]:
        with execute_query(
            ctx,
            query,
            format_="JSONEachRow",
            timeout=timeout,
            settings=query_settings,
            stream=True,
            parameters=table_ref_parameters(table_name),
            from_time_cond=from_time_cond,
            to_time_cond=to_time_cond,
        ) as resp:
            for line in resp.iter_lines():
                yield ObjListItem.from_json(line)

    return obj_list_iterator


def _orphaned_objects_stat(
    ctx: Context,
    table_name: TableRef,
    from_time_cond: Optional[str],
    to_time_cond: Optional[str],
    query_settings: Dict[str, Any],
    timeout: Optional[int] = None,
) -> Tuple[int, int]:
    query = """
        SELECT count(*) AS count, sum(obj_size) AS size FROM {db:Identifier}.{tbl:Identifier}
        WHERE 1
        {%- if from_time_cond %}
            AND last_modified >= toDateTime({{ from_time_cond|bind }})
        {%- endif %}
        {%- if to_time_cond %}
            AND last_modified <= toDateTime({{ to_time_cond|bind }})
        {%- endif %}
        """

    values = execute_query(
        ctx,
        query,
        format_=OutputFormat.JSON,
        timeout=timeout,
        settings=query_settings,
        parameters=table_ref_parameters(table_name),
        from_time_cond=from_time_cond,
        to_time_cond=to_time_cond,
    )["data"][0]

    return int(values["count"]), int(values["size"])


def _prepare_orphaned_objects_query_cond(
    from_time: Optional[timedelta],
    to_time: Optional[timedelta],
) -> Tuple[Optional[str], Optional[str]]:
    now = datetime.now(timezone.utc)

    from_time_cond = (
        (now - from_time).strftime(DATETIME_FORMAT) if from_time is not None else None
    )
    to_time_cond = (
        (now - to_time).strftime(DATETIME_FORMAT) if to_time is not None else None
    )

    return from_time_cond, to_time_cond


def _sanity_check_before_cleanup(
    ctx: Context,
    orphaned_objects_iterator: Callable,
    ch_client: ClickhouseClient,
    listing_size_in_bucket: int,
    orphaned_blobs_table: TableRef,
    verify_paths_regex: Optional[str],
    dry_run: bool,
) -> None:
    """
    Performs safety checks before deleting objects.
    Uses orphaned_blobs_table to check paths and size of objects to delete.
    """
    size_error_rate_threshold_fraction = ctx.obj["config"]["object_storage"]["clean"][
        "verify_size_error_rate_threshold_fraction"
    ]
    if verify_paths_regex:
        paths_regex = verify_paths_regex
    else:
        paths_regex = ctx.obj["config"]["object_storage"]["clean"][
            "verify_paths_regex"
        ]["shard"]

    paths_regex_compiled = re.compile(paths_regex)

    def raise_or_warn(dry_run: bool, msg: str) -> None:
        if not dry_run:
            raise RuntimeError(msg)

        logging.warning(f"Warning: {msg}")

    def perform_check_paths() -> None:
        """
        Validate that object paths match expected regex pattern.
        This prevents accidental deletion of objects with unexpected paths.
        """
        orphaned_objects_count = int(
            ch_client.query_json_data_first_row(
                query="SELECT count() FROM {db:Identifier}.{tbl:Identifier}",
                parameters=table_ref_parameters(orphaned_blobs_table),
                compact=True,
            )[0]
        )

        # Skip validation if no objects to check
        if orphaned_objects_count == 0:
            return

        # Get a sample path from database for initial validation
        sample_path = ch_client.query_json_data_first_row(
            query="SELECT obj_path FROM {db:Identifier}.{tbl:Identifier} LIMIT 1",
            parameters=table_ref_parameters(orphaned_blobs_table),
            compact=True,
        )[0]

        if not paths_regex_compiled.match(sample_path):
            raise_or_warn(
                dry_run,
                f"Path validation failed: sample path '{sample_path}' doesn't match regex '{paths_regex}'",
            )

        for orphaned_object in orphaned_objects_iterator():
            if not paths_regex_compiled.match(orphaned_object.path):
                raise_or_warn(
                    dry_run,
                    f"Path validation failed: object path '{orphaned_object.path}' doesn't match regex '{paths_regex}'",
                )

    def perform_check_size() -> None:
        """
        Validate that deletion size doesn't exceed safety threshold.
        This prevents accidental deletion of too much data.
        """
        if listing_size_in_bucket == 0:
            return

        # Calculate total size of objects to be deleted
        total_size_to_delete = 0
        for orphaned_object in orphaned_objects_iterator():
            total_size_to_delete += orphaned_object.size

        if total_size_to_delete == 0:
            return

        # Check if deletion size exceeds safety threshold
        if (
            total_size_to_delete
            >= listing_size_in_bucket * size_error_rate_threshold_fraction
        ):
            threshold_percentage = int(size_error_rate_threshold_fraction * 100)
            raise_or_warn(
                dry_run,
                f"Size validation failed: attempting to delete {format_size(total_size_to_delete)} "
                f"which is more than {threshold_percentage}% of total bucket size {format_size(listing_size_in_bucket)}",
            )

    perform_check_paths()
    perform_check_size()


def _collect_remote_blobs(
    ctx: Context,
    from_time: Optional[timedelta],
    to_time: timedelta,
    object_name_prefix: str,
    remote_blobs_table: TableRef,
) -> None:
    """
    Traverse S3 disk's bucket and put object names to the ClickHouse table.
    """
    disk_conf: S3DiskConfiguration = ctx.obj["disk_configuration"]

    prefix = object_name_prefix or disk_conf.prefix
    prefix = os.path.join(prefix, "")

    logging.info(
        f"Collecting objects... (Disk: '{disk_conf.name}', Endpoint '{disk_conf.endpoint_url}', Bucket: '{disk_conf.bucket_name}', Prefix: '{prefix}')",
    )

    obj_paths_batch: List[ObjListItem] = []
    counter = 0
    now = datetime.now(timezone.utc)
    for obj in s3_object_storage_iterator(
        ctx.obj["disk_configuration"],
        ctx.obj["config"]["object_storage"]["retries"],
        object_name_prefix=prefix,
    ):
        if obj.last_modified > now - to_time:
            continue
        if from_time is not None and obj.last_modified < now - from_time:
            continue

        obj_paths_batch.append(ObjListItem(obj.last_modified, obj.key, obj.size))
        counter += 1
        if len(obj_paths_batch) >= INSERT_BATCH_SIZE:
            _insert_remote_blobs_batch(ctx, obj_paths_batch, remote_blobs_table)
            obj_paths_batch.clear()

    # Insert the last batch (might be shorter)
    if obj_paths_batch:
        _insert_remote_blobs_batch(ctx, obj_paths_batch, remote_blobs_table)

    logging.info("Collected {} objects", counter)


def _insert_remote_blobs_batch(
    ctx: Context, obj_paths_batch: List[ObjListItem], remote_blobs_table: TableRef
) -> None:
    """
    Insert batch of object names to the listing table.
    """
    batch_values = ",".join(
        f"('{item.last_modified.strftime(DATETIME_FORMAT)}',{quote_string(item.path)},{item.size})"
        for item in obj_paths_batch
    )
    execute_query(
        ctx,
        f"INSERT INTO {remote_blobs_table.sql} (last_modified, obj_path, obj_size) VALUES {batch_values}",
        format_=None,
        log_query=False,
    )


def _insert_local_blobs_batch(
    ctx: Context,
    obj_paths_batch: List[S3ObjectLocalInfo],
    local_blobs_table: TableRef,
    replica: str,
    state: LocalState,
    disk_conf: S3DiskConfiguration,
) -> None:
    """
    Insert batch of object names to the listing table.
    """
    batch_values = ",".join(
        f"({quote_string(replica)},{quote_string(get_object_storage_key(disk_conf.prefix, item))},'{state}',{item.size},1)"
        for item in obj_paths_batch
    )
    execute_query(
        ctx,
        f"INSERT INTO {local_blobs_table.sql} (replica, obj_path, state, obj_size, ref_count) VALUES {batch_values}",
        format_=None,
        log_query=False,
    )


def _drop_service_table(
    ctx: Context,
    table_name: TableRef,
    new_keeper_path: Optional[str],
) -> None:
    """Drop a service table on the shard, then remove unused Keeper roots.

    Remove leftover Keeper nodes of removed replicas so that recreating the table
    at the same path does not leave the new replicas in read-only mode.
    """
    keeper_paths: set[str] = set()
    # Callers use a fresh UUID path when hosts are excluded. Their old roots must
    # survive even while the excluded replicas are temporarily inactive.
    if new_keeper_path is not None and not shard_has_decommissioned_hosts(ctx):
        new_keeper_path = format_path(ctx, new_keeper_path)
        keeper_paths.add(new_keeper_path)
        rows = execute_query(
            ctx,
            "SELECT zookeeper_path FROM system.replicas "
            "WHERE database = {db:String} AND table = {tbl:String}",
            parameters={"db": table_name.database, "tbl": table_name.table},
            format_="JSON",
        )["data"]
        keeper_paths.update(row["zookeeper_path"] for row in rows)

    for keeper_path in keeper_paths:
        if not keeper_path.startswith("/") or not keeper_path.strip("/"):
            raise ValueError(f"Invalid service table Keeper path: {keeper_path!r}")

    delete_table(ctx, table_name.database, table_name.table, shard=True)

    if not keeper_paths:
        return

    with zk_client(ctx) as zk:
        for keeper_path in sorted(keeper_paths):
            replicas_path = f"{keeper_path}/replicas"
            for replica in get_children(zk, replicas_path):
                if zk.exists(f"{replicas_path}/{replica}/is_active"):
                    if keeper_path == new_keeper_path:
                        raise RuntimeError(
                            f"Cannot remove service table Keeper path {keeper_path!r}: "
                            f"replica {replica!r} is active"
                        )
                    logging.warning(
                        "Retaining old service table Keeper path {}: replica {} is active",
                        keeper_path,
                        replica,
                    )
                    keeper_paths.remove(keeper_path)
                    break

        timeout = ctx.obj["config"]["clickhouse"]["drop_table_timeout"]
        delete_recursive(zk, sorted(keeper_paths), delete_timeout=timeout)


def _create_remote_blobs_table(
    ctx: Context,
    table_name: TableRef,
    replica_zk_prefix: str,
    storage_policy: str,
    replicated: bool,
    drop_existing_table: bool = False,
) -> None:
    keeper_name = table_name.display
    if replicated and shard_has_decommissioned_hosts(ctx):
        keeper_name += f"_{uuid.uuid4().hex}"
    keeper_path = f"{replica_zk_prefix}/{{shard}}/{keeper_name}"
    if drop_existing_table:
        _drop_service_table(ctx, table_name, keeper_path if replicated else None)

    engine = (
        "ReplicatedMergeTree" + f"({quote_string(keeper_path)}, '{{replica}}')"
        if replicated
        else "MergeTree"
    )

    execute_query_on_shard(
        ctx,
        f"""
        CREATE TABLE IF NOT EXISTS {{db:Identifier}}.{{tbl:Identifier}}
            ({REMOTE_BLOBS_COLUMNS})
            ENGINE {engine}
            ORDER BY (last_modified, obj_path)
            SETTINGS storage_policy = {quote_string(storage_policy)}
        """,
        parameters=table_ref_parameters(table_name),
        format_=None,
    )


def _create_local_blobs_table(
    ctx: Context,
    table_name: TableRef,
    storage_policy: str,
    drop_existing_table: bool,
) -> None:
    if drop_existing_table:
        delete_table(ctx, table_name.database, table_name.table)

    execute_query(
        ctx,
        f"""
            CREATE TABLE IF NOT EXISTS {{db:Identifier}}.{{tbl:Identifier}}
                (replica String,
                obj_path String,
                state Enum('{LocalState.ACTIVE}', '{LocalState.SHADOW}', '{LocalState.DETACHED}'),
                obj_size UInt64,
                ref_count UInt32)
                ENGINE MergeTree
                ORDER BY (replica, obj_path, state)
                SETTINGS storage_policy = {quote_string(storage_policy)}
        """,
        parameters=table_ref_parameters(table_name),
        format_=None,
    )


def _create_orphaned_blobs_table(
    ctx: Context,
    table_name: TableRef,
    storage_policy: str,
    drop_existing_table: bool,
) -> None:
    if drop_existing_table:
        delete_table(ctx, table_name.database, table_name.table)

    execute_query(
        ctx,
        f"""
            CREATE TABLE IF NOT EXISTS {{db:Identifier}}.{{tbl:Identifier}}
                (last_modified DateTime, obj_path String, obj_size UInt64)
                ENGINE MergeTree
                ORDER BY obj_path
                SETTINGS storage_policy = {quote_string(storage_policy)}
        """,
        parameters=table_ref_parameters(table_name),
        format_=None,
    )


def _create_space_usage_table(
    ctx: Context,
    space_usage_table_name: TableRef,
    replica_zk_prefix: str,
    storage_policy: str,
    drop_existing_table: bool = True,
) -> None:
    replicated = has_zk()
    keeper_name = space_usage_table_name.display
    if drop_existing_table and shard_has_decommissioned_hosts(ctx):
        keeper_name += f"_{uuid.uuid4().hex}"
    keeper_path = f"{replica_zk_prefix}/{{shard}}/{keeper_name}"
    if drop_existing_table:
        _drop_service_table(
            ctx, space_usage_table_name, keeper_path if replicated else None
        )

    engine = (
        "ReplicatedMergeTree" + f"({quote_string(keeper_path)}, '{{replica}}')"
        if replicated
        else "MergeTree"
    )

    execute_query_on_shard(
        ctx,
        f"""
            CREATE TABLE IF NOT EXISTS {{db:Identifier}}.{{tbl:Identifier}}
                (replica Array(String),
                state Enum('{State.ACTIVE}', '{State.UNIQUE_FROZEN}', '{State.UNIQUE_DETACHED}', '{State.ORPHANED}'),
                size UInt64)
                ENGINE {engine}
                ORDER BY (replica, state)
                SETTINGS storage_policy = {quote_string(storage_policy)}
        """,
        parameters=table_ref_parameters(space_usage_table_name),
        format_=None,
    )


def _get_fill_local_blobs_table_query() -> str:
    return f"""
        INSERT INTO {{db:Identifier}}.{{tbl:Identifier}}
            SELECT
                hostName(),
                remote_path,
                multiIf(
                    position(local_path, 'shadow/') > 0, '{LocalState.SHADOW}',
                    position(local_path, 'detached/') > 0, '{LocalState.DETACHED}',
                    '{LocalState.ACTIVE}'
                ) AS status,
                size AS obj_size,
                1 AS ref_count
                FROM {{{{ remote_data_paths_table }}}}
                WHERE disk_name = {{{{ disk_name|bind }}}}
                SETTINGS skip_unavailable_shards=0, traverse_shadow_remote_data_paths=1
    """


def _get_fill_space_usage_query(
    ctx: Context,
) -> list[Query]:
    """
    CTE with INSERT supported since 25.3.
    """
    if match_ch_version(ctx, "25.3"):
        queries = [
            f"""
            WITH
            aggregated_blobs AS (
                SELECT
                    arraySort(groupArray(replica)) as replica,
                    obj_path,
                    state,
                    sum(obj_size) as sum_size,
                    sum(ref_count) as ref_count
                FROM {{local_db:Identifier}}.{{local_tbl:Identifier}}
                GROUP BY obj_path, state
            ),
            active AS (
                SELECT
                    replica,
                    sum(sum_size / ref_count) as size
                FROM aggregated_blobs
                WHERE state = '{LocalState.ACTIVE}'
                GROUP BY replica
            ),
            unique_frozen AS (
                SELECT
                    replica,
                    sum(sum_size / ref_count) as size
                FROM aggregated_blobs
                WHERE state = '{LocalState.SHADOW}'
                AND obj_path NOT IN (
                    SELECT obj_path FROM aggregated_blobs WHERE state = '{LocalState.ACTIVE}'
                )
                GROUP BY replica
            ),
            unique_detached AS (
                SELECT
                    replica,
                    sum(sum_size / ref_count) as size
                FROM aggregated_blobs
                WHERE state = '{LocalState.DETACHED}'
                AND obj_path NOT IN (
                    SELECT obj_path FROM aggregated_blobs WHERE state IN ('{LocalState.ACTIVE}', '{LocalState.SHADOW}')
                )
                GROUP BY replica
            )
            INSERT INTO {{dst_db:Identifier}}.{{dst_tbl:Identifier}} (replica, state, size)
                SELECT replica, '{State.ACTIVE}', size FROM active
                UNION ALL
                SELECT replica, '{State.UNIQUE_FROZEN}', size FROM unique_frozen
                UNION ALL
                SELECT replica, '{State.UNIQUE_DETACHED}', size FROM unique_detached
                UNION ALL
                SELECT ['{UNKNOWN_REPLICAS_NAME}'], '{State.ORPHANED}', toFloat64(sum(obj_size)) FROM {{orphaned_db:Identifier}}.{{orphaned_tbl:Identifier}}
        """
        ]
    else:
        query_active = f"""
            INSERT INTO {{dst_db:Identifier}}.{{dst_tbl:Identifier}}
                SELECT
                    replica,
                    '{State.ACTIVE}',
                    sum(sum_size / ref_count)
                FROM (
                    SELECT
                        arraySort(groupArray(replica)) as replica,
                        obj_path,
                        state,
                        sum(obj_size) as sum_size,
                        sum(ref_count) as ref_count
                    FROM {{local_db:Identifier}}.{{local_tbl:Identifier}}
                    WHERE state = '{LocalState.ACTIVE}'
                    GROUP BY obj_path, state
                )
                GROUP BY replica
        """
        query_frozen = f"""
            INSERT INTO {{dst_db:Identifier}}.{{dst_tbl:Identifier}}
                SELECT
                    replica,
                    '{State.UNIQUE_FROZEN}',
                    sum(sum_size / ref_count)
                FROM (
                    SELECT
                        arraySort(groupArray(replica)) as replica,
                        obj_path,
                        state,
                        sum(obj_size) as sum_size,
                        sum(ref_count) as ref_count
                    FROM {{local_db:Identifier}}.{{local_tbl:Identifier}}
                    WHERE state = '{LocalState.SHADOW}'
                    AND obj_path NOT IN (
                        SELECT obj_path FROM {{local_db:Identifier}}.{{local_tbl:Identifier}} WHERE state = '{LocalState.ACTIVE}'
                    )
                    GROUP BY obj_path, state
                )
                GROUP BY replica
        """
        query_detached = f"""
            INSERT INTO {{dst_db:Identifier}}.{{dst_tbl:Identifier}}
                SELECT
                    replica,
                    '{State.UNIQUE_DETACHED}',
                    sum(sum_size / ref_count)
                FROM (
                    SELECT
                        arraySort(groupArray(replica)) as replica,
                        obj_path,
                        state,
                        sum(obj_size) as sum_size,
                        sum(ref_count) as ref_count
                    FROM {{local_db:Identifier}}.{{local_tbl:Identifier}}
                    WHERE state = '{LocalState.DETACHED}'
                    AND obj_path NOT IN (
                        SELECT obj_path FROM {{local_db:Identifier}}.{{local_tbl:Identifier}} WHERE state IN ('{LocalState.ACTIVE}', '{LocalState.SHADOW}')
                    )
                    GROUP BY obj_path, state
                )
                GROUP BY replica
        """
        query_orphaned = f"""
            INSERT INTO {{dst_db:Identifier}}.{{dst_tbl:Identifier}}
                SELECT ['{UNKNOWN_REPLICAS_NAME}'], '{State.ORPHANED}', toFloat64(sum(obj_size)) FROM {{orphaned_db:Identifier}}.{{orphaned_tbl:Identifier}}
        """

        queries = [query_active, query_frozen, query_detached, query_orphaned]

    return [Query(query) for query in queries]


def _check_schema_mismatch_for_remote_blobs(create_query: str) -> bool:
    """
    Check if table schema is changed and table should be recreated
    """

    def _get_columns_dict(columns_str: str) -> dict[str, str]:
        res = {}
        columns_str = columns_str.strip("()")
        columns_list = [name_type.strip() for name_type in columns_str.split(",")]
        name_type_list = [name_type.split() for name_type in columns_list]

        for name_type_arr in name_type_list:
            name = name_type_arr[0].strip("`")
            c_type = name_type_arr[1]
            res[name] = c_type

        return res

    m = re.search(r"CREATE TABLE .* \((.*)\) ENGINE", create_query)
    logging.warning(m)
    if m:
        existing_columns = _get_columns_dict(m[1])
        new_columns = _get_columns_dict(REMOTE_BLOBS_COLUMNS)

        return existing_columns == new_columns

    raise RuntimeError(
        "Can't find columns in table create query for remote blobs table"
    )
