from pathlib import Path
from typing import Any
from unittest.mock import Mock, patch

import pytest
from click import Context

from ch_tools.chadmin.internal import reshard_rows_resume as recovery
from ch_tools.chadmin.internal.reshard_rows import reshard_rows


def test_resume_publication(cluster: tuple[Context, list[str]], tmp_path: Path) -> None:
    ctx, hosts = cluster
    ctx.obj["config"] = {"clickhouse": {"timeout": 30}}
    client = ctx.obj["chcli"]
    for index, host in enumerate(hosts):
        if index < 2:
            client.query(
                "CREATE TABLE history (id UInt64) ENGINE=MergeTree ORDER BY id",
                host=host,
            )
            client.query(
                f"INSERT INTO history SELECT number+{index*12} FROM numbers(12)",
                host=host,
            )
        shard = 1 if index == 0 else 2
        client.query(
            f"CREATE TABLE received (id UInt64) ENGINE=ReplicatedMergeTree('/received/{shard}','r{index}') "
            "PARTITION BY intDiv(id,8) ORDER BY id",
            host=host,
        )
    run = recovery._ddl
    publications = []

    def lost_reply(context: Context, sql: str, host: str, tag: str) -> None:
        run(context, sql, host, tag)
        if " REPLACE PARTITION " in sql:
            publications.append((sql, host))
            if len(publications) == 3:
                raise TimeoutError("lost second partition publication response")

    def copy() -> None:
        reshard_rows(
            ctx,
            "sources",
            "default.history",
            None,
            False,
            "test",
            "default.received",
            "id",
            True,
        )

    with patch(
        "ch_tools.chadmin.internal.reshard_rows_common.get_clickhouse_config",
        return_value=Mock(data_path=tmp_path),
    ):
        with (
            patch.object(recovery, "_ddl", side_effect=lost_reply),
            pytest.raises(TimeoutError),
        ):
            copy()
        (journal,) = (tmp_path / "flags").glob(
            "chadmin-reshard-rows-" + "[0-9a-f]" * 64
        )
        assert '"next": 1' in journal.read_text()
        with patch.object(recovery, "_ddl", wraps=run) as resumed:
            copy()
        assert all(
            call.args[1] != publications[-1][0] or call.args[2] != publications[-1][1]
            for call in resumed.call_args_list
        )
    assert not journal.exists()
    for i, host in enumerate(hosts):
        values = client.query(
            "SELECT groupArray(id) FROM (SELECT id FROM received ORDER BY id)",
            host=host,
        )
        expected = [n for n in range(24) if (n % 3 < 2) == (i == 0)]
        assert values == str(expected).replace(" ", "")
        assert (
            client.query(
                "SELECT count() FROM system.tables WHERE startsWith(name,'_chadmin_reshard_')",
                host=host,
            )
            == "0"
        )


def test_resume_partial_staging(
    cluster: tuple[Context, list[str]], tmp_path: Path
) -> None:
    ctx, hosts = cluster
    ctx.obj["config"] = {"clickhouse": {"timeout": 30}}
    client = ctx.obj["chcli"]
    for index, host in enumerate(hosts[:2]):
        for name in ("src_local", "dst_local"):
            client.query(
                f"CREATE TABLE {name} (p UInt32) ENGINE=MergeTree PARTITION BY p ORDER BY p",
                host=host,
            )
        client.query(f"INSERT INTO src_local VALUES (1),({index+2})", host=host)
    client.query(
        "CREATE TABLE route AS dst_local ENGINE=Distributed(sources,default,dst_local,p)"
    )

    def copy(dry: bool = False) -> None:
        reshard_rows(
            ctx, "sources", "default.src_local", "default.route", dry, resumable=True
        )

    query = recovery.execute_query

    def interrupt(context: Context, sql: str, **kwargs: Any) -> object:
        result = query(context, sql, **kwargs)
        if sql.startswith("INSERT INTO FUNCTION"):
            raise TimeoutError("interrupted during staging")
        return result

    with patch(
        "ch_tools.chadmin.internal.reshard_rows_common.get_clickhouse_config",
        return_value=Mock(data_path=tmp_path),
    ):
        copy(dry=True)
        assert not (tmp_path / "flags").exists()
        with (
            patch.object(recovery, "execute_query", side_effect=interrupt),
            pytest.raises(TimeoutError),
        ):
            copy()
        assert client.query("SELECT count() FROM route") == "0"
        copy()
    assert client.query("SELECT count(), sum(p) FROM route") == "4\t7"
