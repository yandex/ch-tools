import json
import os
import re
from typing import Any, Dict, List, Optional

from click import Context

from ch_tools.chadmin.internal.clickhouse_disks import remove_from_ch_disk
from ch_tools.chadmin.internal.system import match_ch_version
from ch_tools.chadmin.internal.utils import execute_query, get_remote_table_for_hosts
from ch_tools.common import logging


def list_parts(
    ctx: Context,
    *,
    database: Optional[str] = None,
    exact_table: bool = False,
    exact_disk: bool = False,
    exact_part: bool = False,
    exclude_database_pattern: Optional[str] = None,
    table: Optional[str] = None,
    partition_id: Optional[str] = None,
    min_partition_id: Optional[str] = None,
    max_partition_id: Optional[str] = None,
    part_name: Optional[str] = None,
    disk_name: Optional[str] = None,
    level: Optional[int] = None,
    min_level: Optional[int] = None,
    max_level: Optional[int] = None,
    min_size: Optional[int] = None,
    max_size: Optional[int] = None,
    active: Optional[bool] = None,
    order_by: Optional[str] = None,
    limit: Optional[int] = None,
    use_part_list_from_json: Optional[str] = None,
    remote_replica: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """
    List data parts.
    """
    if use_part_list_from_json:
        return read_and_validate_parts_from_json(use_part_list_from_json)["data"]

    order_by = {
        "size": "bytes_on_disk DESC",
        "rows": "rows DESC",
        None: "database, table, name",
    }[order_by]

    parts_table = (
        get_remote_table_for_hosts(ctx, "system.parts", [remote_replica])
        if remote_replica
        else "system.parts"
    )

    query = """
        SELECT
            database,
            table,
            engine,
            partition_id,
            name,
            part_type,
            active,
            disk_name,
            path,
            min_time,
            max_time,
            rows,
            bytes_on_disk,
            modification_time,
            delete_ttl_info_min,
            delete_ttl_info_max,
            move_ttl_info.expression,
            move_ttl_info.min,
            move_ttl_info.max,
            default_compression_codec,
            recompression_ttl_info.expression,
            recompression_ttl_info.min,
            recompression_ttl_info.max,
            group_by_ttl_info.expression,
            group_by_ttl_info.min,
            group_by_ttl_info.max,
            rows_where_ttl_info.expression,
            rows_where_ttl_info.min,
            rows_where_ttl_info.max,
            projections
        FROM {{ parts_table }}
        {% if database -%}
        WHERE database {{ format_str_match(database, exact_table) }}
        {% else -%}
        WHERE database NOT IN ('information_schema', 'INFORMATION_SCHEMA')
        {% endif -%}
        {% if exclude_database_pattern -%}
          AND database NOT {{ format_str_match(exclude_database_pattern) }}
        {% endif -%}
        {% if partition_id -%}
          AND partition_id {{ format_str_match(partition_id, exact_part) }}
        {% endif -%}
        {% if min_partition_id -%}
          AND partition_id >= {{ min_partition_id|bind }}
        {% endif -%}
        {% if max_partition_id -%}
          AND partition_id <= {{ max_partition_id|bind }}
        {% endif -%}
        {% if part_name -%}
          AND name {{ format_str_match(part_name, exact_part) }}
        {% endif -%}
        {% if table -%}
          AND table {{ format_str_match(table, exact_table) }}
        {% endif -%}
        {% if disk_name -%}
          AND disk_name {{ format_str_match(disk_name, exact_disk) }}
        {% endif -%}
        {% if level is not none -%}
          AND level = {{ level }}
        {% endif -%}
        {% if min_level is not none -%}
          AND level >= {{ min_level }}
        {% endif -%}
        {% if max_level is not none -%}
          AND level <= {{ max_level }}
        {% endif -%}
        {% if min_size is not none -%}
          AND bytes_on_disk >= {{ min_size }}
        {% endif -%}
        {% if max_size is not none -%}
          AND bytes_on_disk <= {{ max_size }}
        {% endif -%}
        {% if active -%}
          AND active
        {% endif -%}
        ORDER BY database, table, name
        {% if limit -%}
        LIMIT {{ limit }}
        {% endif -%}
        """
    return execute_query(
        ctx,
        query,
        database=database,
        exact_table=exact_table,
        exact_disk=exact_disk,
        exact_part=exact_part,
        exclude_database_pattern=exclude_database_pattern,
        table=table,
        parts_table=parts_table,
        partition_id=partition_id,
        min_partition_id=min_partition_id,
        max_partition_id=max_partition_id,
        part_name=part_name,
        disk_name=disk_name,
        level=level,
        min_level=min_level,
        max_level=max_level,
        min_size=min_size,
        max_size=max_size,
        active=active,
        order_by=order_by,
        limit=limit,
        format_="JSON",
    )["data"]


def list_detached_parts(
    ctx: Context,
    *,
    database: Optional[str] = None,
    exact_table: bool = False,
    exact_part: bool = False,
    exclude_database_pattern: Optional[str] = None,
    table: Optional[str] = None,
    partition_id: Optional[str] = None,
    min_partition_id: Optional[str] = None,
    max_partition_id: Optional[str] = None,
    part_name: Optional[str] = None,
    disk_name: Optional[str] = None,
    level: Optional[int] = None,
    min_level: Optional[int] = None,
    max_level: Optional[int] = None,
    reason: Optional[str] = None,
    limit: Optional[int] = None,
    use_part_list_from_json: Optional[str] = None,
    use_part_list_required_columns_list: Optional[List[str]] = None,
    empty_reason_min_age: Optional[int] = None,
    non_empty_reason_min_age: Optional[int] = None,
    include_size: bool = True,
) -> List[Dict[str, Any]]:
    """
    List detached data parts.

    Age-filtered results include disks_count across all copies of each part,
    including copies excluded by the selection filters.
    Set include_size=False to omit the costly bytes_on_disk column from the query.
    """
    filter_by_age = (
        empty_reason_min_age is not None or non_empty_reason_min_age is not None
    )
    if filter_by_age:
        if not match_ch_version(ctx, "23.9"):
            raise RuntimeError(
                "Detached part age filtering requires ClickHouse 23.9 or above"
            )
    if use_part_list_from_json:
        return read_and_validate_parts_from_json(
            use_part_list_from_json, use_part_list_required_columns_list
        )["data"]

    query = """
        SELECT
            database,
            table,
            partition_id,
            name,
            disk "disk_name",
            path,
        {% if include_size -%}
            bytes_on_disk,
        {% endif -%}
            reason
        {% if filter_by_age -%}
            , disks_count
        {% endif -%}
        FROM
        {% if filter_by_age -%}
        (
            SELECT
                database,
                table,
                partition_id,
                name,
                disk,
                path,
            {% if include_size -%}
                bytes_on_disk,
            {% endif -%}
                reason,
                modification_time,
                level,
                uniqExact(disk) OVER (
                    PARTITION BY database, table, name
                ) AS disks_count
            FROM system.detached_parts
        )
        {% else -%}
            system.detached_parts
        {% endif -%}
        {% if database -%}
        WHERE database {{ format_str_match(database, exact_table) }}
        {% else -%}
        WHERE database NOT IN ('information_schema', 'INFORMATION_SCHEMA')
        {% endif -%}
        {% if exclude_database_pattern -%}
          AND database NOT {{ format_str_match(exclude_database_pattern) }}
        {% endif -%}
        {% if partition_id -%}
          AND partition_id {{ format_str_match(partition_id, exact_part) }}
        {% endif -%}
        {% if min_partition_id -%}
          AND partition_id >= {{ min_partition_id|bind }}
        {% endif -%}
        {% if max_partition_id -%}
          AND partition_id <= {{ max_partition_id|bind }}
        {% endif -%}
        {% if part_name -%}
          AND name {{ format_str_match(part_name, exact_part) }}
        {% endif -%}
        {% if table -%}
          AND table {{ format_str_match(table, exact_table) }}
        {% endif -%}
        {% if disk_name -%}
          AND disk {{ format_str_match(disk_name) }}
        {% endif -%}
        {% if level is not none -%}
          AND level = {{ level }}
        {% endif -%}
        {% if min_level is not none -%}
          AND level >= {{ min_level }}
        {% endif -%}
        {% if max_level is not none -%}
          AND level <= {{ max_level }}
        {% endif -%}
        {% if reason is not none -%}
          AND reason {{ format_str_match(reason) }}
        {% endif -%}
        {% if filter_by_age -%}
          AND (
            0
            {% if non_empty_reason_min_age -%}
            OR (
              reason != ''
              AND modification_time < now() - INTERVAL {{ non_empty_reason_min_age }} SECOND
            )
            {% endif -%}
            {% if empty_reason_min_age -%}
            OR (
              reason = ''
              AND modification_time < now() - INTERVAL {{ empty_reason_min_age }} SECOND
            )
            {% endif -%}
          )
        {% endif -%}
        ORDER BY database, table, name
        {% if limit -%}
        LIMIT {{ limit }}
        {% endif -%}
        """
    return execute_query(
        ctx,
        query,
        database=database,
        exact_table=exact_table,
        exact_part=exact_part,
        exclude_database_pattern=exclude_database_pattern,
        table=table,
        partition_id=partition_id,
        min_partition_id=min_partition_id,
        max_partition_id=max_partition_id,
        part_name=part_name,
        disk_name=disk_name,
        level=level,
        min_level=min_level,
        max_level=max_level,
        reason=reason,
        filter_by_age=filter_by_age,
        empty_reason_min_age=empty_reason_min_age,
        non_empty_reason_min_age=non_empty_reason_min_age,
        include_size=include_size,
        limit=limit,
        format_="JSON",
    )["data"]


def get_disks(ctx: Context) -> Dict[str, Dict[str, str]]:
    """
    Get disks.
    """
    query = """
        SELECT name, path, type FROM system.disks
        """
    disks = execute_query(
        ctx,
        query,
        format_="JSON",
    )["data"]

    return {disk["name"]: disk for disk in disks}


def attach_part(
    ctx: Context,
    database: str,
    table: str,
    part_name: str,
    dry_run: bool = False,
    *,
    echo: bool = True,
) -> None:
    """
    Attach the specified data part.
    """
    timeout = ctx.obj["config"]["clickhouse"]["alter_table_timeout"]
    query = "ALTER TABLE {{ db|bind_identifier }}.{{ tbl|bind_identifier }} ATTACH PART {{ part|literal }}"
    execute_query(
        ctx,
        query,
        db=database,
        tbl=table,
        part=part_name,
        timeout=timeout,
        format_=None,
        echo=echo,
        dry_run=dry_run,
    )


def detach_part(
    ctx: Context,
    database: str,
    table: str,
    part_name: str,
    dry_run: bool = False,
) -> None:
    """
    Detach the specified data part.
    """
    timeout = ctx.obj["config"]["clickhouse"]["alter_table_timeout"]
    query = "ALTER TABLE {{ db|bind_identifier }}.{{ tbl|bind_identifier }} DETACH PART {{ part|literal }}"
    execute_query(
        ctx,
        query,
        db=database,
        tbl=table,
        part=part_name,
        timeout=timeout,
        format_=None,
        echo=True,
        dry_run=dry_run,
    )


def move_part(
    ctx: Context,
    database: str,
    table: str,
    part_name: str,
    new_disk_name: str,
    sync_mode: bool = True,
    dry_run: bool = False,
) -> None:
    """
    Move the specified data part.
    """
    timeout = ctx.obj["config"]["clickhouse"]["alter_table_timeout"]

    settings = {}
    if sync_mode is False:
        settings["alter_move_to_space_execute_async"] = 1

    query = (
        "ALTER TABLE {{ db|bind_identifier }}.{{ tbl|bind_identifier }} MOVE PART {{ part|literal }}"
        " TO DISK {{ disk|literal }}"
    )
    execute_query(
        ctx,
        query,
        db=database,
        tbl=table,
        part=part_name,
        disk=new_disk_name,
        settings=settings,
        timeout=timeout,
        format_=None,
        echo=True,
        dry_run=dry_run,
    )


def drop_part(
    ctx: Context,
    database: str,
    table: str,
    part_name: str,
    dry_run: bool = False,
) -> None:
    """
    Drop the specified data part.
    """
    timeout = ctx.obj["config"]["clickhouse"]["alter_table_timeout"]
    query = "ALTER TABLE {{ db|bind_identifier }}.{{ tbl|bind_identifier }} DROP PART {{ part|literal }}"
    execute_query(
        ctx,
        query,
        db=database,
        tbl=table,
        part=part_name,
        timeout=timeout,
        format_=None,
        echo=True,
        dry_run=dry_run,
    )


def drop_detached_part(
    ctx: Context,
    database: str,
    table: str,
    part_name: str,
    dry_run: bool = False,
    *,
    retry_max_attempts: Optional[int] = None,
) -> None:
    """
    Drop the specified detached data part.
    """
    timeout = ctx.obj["config"]["clickhouse"]["alter_table_timeout"]
    query = "ALTER TABLE {{ db|bind_identifier }}.{{ tbl|bind_identifier }} DROP DETACHED PART {{ part|literal }}"
    execute_query(
        ctx,
        query,
        db=database,
        tbl=table,
        part=part_name,
        timeout=timeout,
        format_=None,
        echo=True,
        dry_run=dry_run,
        retry_max_attempts=retry_max_attempts,
    )


def delete_detached_part(
    ctx: Context,
    part: Dict[str, Any],
    disks: Dict[str, Dict[str, str]],
    dry_run: bool = False,
) -> None:
    if part_has_suffix(part["name"]):
        drop_detached_part_from_disk(
            disks[part["disk_name"]], part["path"], dry_run=dry_run
        )
    else:
        drop_detached_part(
            ctx, part["database"], part["table"], part["name"], dry_run=dry_run
        )


def drop_detached_part_from_disk(
    disk: Dict[str, str],
    path: str,
    dry_run: bool = False,
) -> None:
    """
    Drop the specified detached data part using clickhouse-disks.
    """
    # removeprefix() is not allowed for Python < 3.9
    assert path.startswith(disk["path"])
    path_on_disk = path[len(disk["path"]) :]

    remove_from_ch_disk(disk["name"], path_on_disk, dry_run=dry_run)


def remove_detached_part_prefix_on_disk(
    part_path: str,
    part_prefix: str,
    dry_run: bool = False,
    *,
    log_move: bool = True,
) -> None:
    path_splitted = part_path.split("/")
    if path_splitted[-1].startswith(part_prefix):
        path_splitted[-1] = path_splitted[-1][len(part_prefix) :]
    else:
        raise RuntimeError(f"Unexpected prefix {part_path}")
    from_path = part_path
    to_path = os.path.join("/", *path_splitted)

    if log_move:
        logging.info(
            "{} {} -> {}",
            "Would move" if dry_run else "Move",
            from_path,
            to_path,
        )

    if not os.path.exists(from_path):
        ## fine , assuming that we already moved this dir
        logging.warning(
            f"Source path missing during move: {from_path} (expected to move to {to_path})"
        )
    if not dry_run:
        os.rename(from_path, to_path)


def list_part_log(
    ctx: Context,
    cluster: Optional[str] = None,
    database: Optional[str] = None,
    exclude_database_pattern: Optional[str] = None,
    table: Optional[str] = None,
    partition: Optional[str] = None,
    part: Optional[str] = None,
    min_date: Optional[str] = None,
    max_date: Optional[str] = None,
    min_time: Optional[str] = None,
    max_time: Optional[str] = None,
    event_type: Optional[str] = None,
    exclude_event_type: Optional[str] = None,
    failed: Optional[bool] = None,
    order_by: Optional[str] = None,
    limit: Optional[int] = None,
) -> List[Dict[str, Any]]:
    order_by = {
        "size": "size_in_bytes DESC",
        "rows": "rows DESC",
        "peak_memory_usage": "peak_memory_usage DESC",
        "time": "event_time DESC",
        None: "event_time DESC",
    }[order_by]

    query = """
        SELECT
        {% if cluster %}
             hostName() "host",
        {% endif %}
             event_time,
             event_type,
             merge_reason,
             duration_ms,
             database,
             table,
             partition_id,
             part_name,
             part_type,
             disk_name,
             rows,
             size_in_bytes,
             merged_from,
             read_rows,
             read_bytes,
             peak_memory_usage,
             exception
        {% if cluster %}
        FROM clusterAllReplicas({{ cluster|bind }}, system.part_log)
        {% else %}
        FROM system.part_log
        {% endif %}
        {% if database %}
        WHERE database {{ format_str_match(database) }}
        {% else %}
        WHERE database NOT IN ('information_schema', 'INFORMATION_SCHEMA')
        {% endif %}
        {% if exclude_database_pattern %}
          AND database NOT {{ format_str_match(exclude_database_pattern) }}
        {% endif %}
        {% if table %}
          AND table {{ format_str_match(table) }}
        {% endif %}
        {% if partition %}
          AND partition_id {{ format_str_match(partition) }}
        {% endif %}
        {% if part %}
          AND part_name {{ format_str_match(part) }}
        {% endif %}
        {% if min_date %}
          AND event_date >= toDate({{ min_date|bind }})
        {% elif min_time %}
          AND event_date >= toDate({{ min_time|bind }})
        {% endif %}
        {% if max_date %}
          AND event_date <= toDate({{ max_date|bind }})
        {% elif max_time %}
          AND event_date <= toDate({{ max_time|bind }})
        {% endif %}
        {% if not min_date and not max_date and not min_time and not max_time %}
          AND event_date = today()
        {% endif %}
        {% if min_time %}
          AND event_time - INTERVAL duration_ms/1000 second >= toDateTime({{ min_time|bind }})
        {% endif %}
        {% if max_time %}
          AND event_time <= toDateTime({{ max_time|bind }})
        {% endif %}
        {% if event_type %}
          AND event_type::text {{ format_str_match(event_type) }}
        {% endif %}
        {% if exclude_event_type %}
          AND event_type::text NOT {{ format_str_match(exclude_event_type) }}
        {% endif %}
        {% if failed is true -%}
          AND exception != ''
        {% elif failed is false -%}
          AND exception = ''
        {% endif -%}
        ORDER BY {{ order_by }}
        {% if limit %}
        LIMIT {{ limit }}
        {% endif %}
        """
    return execute_query(
        ctx,
        query,
        cluster=cluster,
        database=database,
        exclude_database_pattern=exclude_database_pattern,
        table=table,
        partition=partition,
        part=part,
        min_date=min_date,
        max_date=max_date,
        min_time=min_time,
        max_time=max_time,
        event_type=event_type,
        exclude_event_type=exclude_event_type,
        order_by=order_by,
        failed=failed,
        limit=limit,
        format_="JSON",
    )["data"]


def read_and_validate_parts_from_json(
    json_path: str, required_columns_: Optional[List[str]] = None
) -> Dict[str, Any]:
    base_exception_str = "Incorrect json file, there are no {corrupted_section}. Use the JSON format for ch query to get correct format."
    required_columns = (
        ["database", "table", "name"] if not required_columns_ else required_columns_
    )
    with open(json_path, "r", encoding="utf-8") as json_file:
        json_obj = json.load(json_file)
        if "data" not in json_obj:
            raise ValueError(base_exception_str.format("data section"))

        part_list = json_obj["data"]
        for p in part_list:
            for column in required_columns:
                if column not in p:
                    raise ValueError(base_exception_str.format(column))
    return json_obj


def part_has_suffix(part_name: str) -> bool:
    return bool(re.match(r".*_try[1-9]$", part_name))
