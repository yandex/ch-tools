from pathlib import Path
from unittest.mock import Mock, patch

import pytest

from ch_tools.chadmin.internal import reshard_rows_common as rows
from ch_tools.chadmin.internal.object_storage.part_recovery_source import (
    TableRef,
    quote_identifier,
)
from ch_tools.chadmin.internal.reshard_rows import _validate_key


def test_distributed_metadata_preserves_nested_key_and_storage_policy() -> None:
    key = "cityHash64(tuple(id, 'a,('), arr[1])"
    engine = f"Distributed('new', 'db', 'd\\'st', {key}, 'policy') SETTINGS fsync_after_insert = 1"
    assert rows._engine_arguments(engine) == [
        "'new'",
        "'db'",
        "'d\\'st'",
        key,
        "'policy'",
    ]
    assert quote_identifier(r"a\b`c") == r"`a\\b``c`"


def test_keeper_aliases_do_not_prove_independent_replication_paths() -> None:
    source = TableRef("old", "events")
    target = rows.Destination("new", TableRef("new", "events"), "id")
    replica = rows.Replica(1, "other:9000", 1, 1, False)
    source_tables = {
        1: {"server_id": "one", "keeper": "default", "path": "/tables/events/"}
    }
    receivers = {
        1: {
            "server_id": "two",
            "keeper": "mirror",
            "path": "/tables/events",
            "engine": "ReplicatedMergeTree",
            "has_ttl": False,
        }
    }
    with (
        patch.object(rows, "local_tables", return_value=receivers),
        pytest.raises(ValueError, match="matching Keeper replication paths"),
    ):
        rows.check_receivers(Mock(), source, source_tables, target, [replica])


def test_auxiliary_keeper_without_catalog_support_fails_closed() -> None:
    with (
        patch.object(rows, "read_rows", return_value=[]),
        pytest.raises(ValueError, match="Cannot verify auxiliary Keeper"),
    ):
        rows._empty_keeper_log(
            Mock(),
            "cluster",
            1,
            {"keeper": "mirror", "path": "/tables/events"},
            rows.READ_SETTINGS,
        )


def test_partial_state_keeps_healthy_receiver_when_cluster_query_fails(
    capsys: pytest.CaptureFixture,
) -> None:
    target = rows.Destination("new", TableRef("db", "events"), "id")
    replicas = [
        rows.Replica(1, "one:19000", 2, 1, False),
        rows.Replica(2, "two:9000", 1, 2, False),
    ]
    metadata = {1: {"server_id": "one"}, 2: {"server_id": "two"}}
    with (
        patch.object(rows, "replica_stats", side_effect=RuntimeError("remote error")),
        patch.object(
            rows,
            "execute_query",
            side_effect=[
                {"data": [{"i": 1, "server_id": "one", "n": "8"}]},
                TimeoutError(),
            ],
        ) as query,
    ):
        rows.report_target(Mock(), target, replicas, metadata)
    for index, call in enumerate(query.call_args_list, 1):
        assert (
            f"clusterAllReplicas('new', system.tables, if(name='events', {index - 1}, {index}))"
            in call.args[1]
        )
        assert "force_optimize_skip_unused_shards=2" in call.args[1]
        assert "replica" not in call.kwargs
    assert capsys.readouterr().err.splitlines() == [
        "Target shard 1 (one:19000): 8 rows",
        "Target shard 2 (two:9000): unavailable",
    ]


def test_direct_target_replica_aliases_cannot_receive_twice() -> None:
    target = rows.Destination("new", TableRef("db", "dst"), "id")
    replicas = [
        rows.Replica(1, host, 1, i, False)
        for i, host in enumerate(("one:9000", "alias:9000"), 1)
    ]
    table = {"server_id": "one", "path": "", "engine": "MergeTree", "has_ttl": False}
    with (
        patch.object(rows, "local_tables", return_value={1: table, 2: table}),
        pytest.raises(ValueError, match="same server"),
    ):
        rows.check_receivers(Mock(), TableRef("db", "src"), {}, target, replicas)


def test_overlapping_routes_share_a_recovery_marker(tmp_path: Path) -> None:
    local = TableRef("db", "dst")
    one = rows.Replica(1, "one:9000", 1, 1, False)
    two = rows.Replica(2, "two:9000", 1, 2, False)
    with (
        patch.object(
            rows, "get_clickhouse_config", return_value=Mock(data_path=tmp_path)
        ),
        patch.object(rows, "require_empty"),
    ):
        marker = rows.claim_target(
            Mock(), rows.Destination("both", local, "id"), [one, two]
        )
        with pytest.raises(RuntimeError, match="earlier delivery is unconfirmed"):
            rows.claim_target(Mock(), rows.Destination("subset", local, "id"), [two])
    assert marker.exists()


def test_unresolved_older_marker_blocks_only_its_destination(tmp_path: Path) -> None:
    flags = tmp_path / "flags"
    flags.mkdir()
    (flags / ("chadmin-reshard-" + "a" * 64)).write_text("old/db.dst\n")
    with patch.object(
        rows, "get_clickhouse_config", return_value=Mock(data_path=tmp_path)
    ):
        with pytest.raises(RuntimeError, match="earlier receiver-specific"):
            rows.claim_target(
                Mock(), rows.Destination("new", TableRef("db", "dst"), "id"), []
            )
        assert rows.claim_target(
            Mock(), rows.Destination("new", TableRef("db", "elsewhere"), "id"), []
        ).exists()


def test_generated_route_treats_the_key_as_one_sql_expression() -> None:
    _validate_key("cityHash64(concat(tags[1], ')/;--', `user.id`))")
    for expression in (
        "id) + (2",
        "(id]",
        "id /* x */",
        "id; SELECT 1",
        "f('unterminated)",
    ):
        with pytest.raises(ValueError):
            _validate_key(expression)
