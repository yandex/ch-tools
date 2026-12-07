from unittest.mock import Mock, patch

import pytest

from ch_tools.chadmin.internal import reshard_rows as rows
from ch_tools.chadmin.internal.object_storage.part_recovery_source import (
    TableRef,
    quote_identifier,
)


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
        }
    }
    with (
        patch.object(rows, "_local_tables", return_value=receivers),
        pytest.raises(ValueError, match="matching Keeper replication paths"),
    ):
        rows._check_receivers(Mock(), source, source_tables, target, [replica])


def test_auxiliary_keeper_without_catalog_support_fails_closed() -> None:
    with (
        patch.object(rows, "_rows", return_value=[]),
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
        rows.Replica(1, "one:9000", 2, 1, False),
        rows.Replica(2, "two:9000", 1, 2, False),
    ]
    metadata = {1: {"server_id": "one"}, 2: {"server_id": "two"}}
    with (
        patch.object(rows, "_replica_stats", side_effect=RuntimeError("remote error")),
        patch.object(
            rows,
            "execute_query",
            side_effect=[{"data": [{"server_id": "one", "n": "8"}]}, TimeoutError()],
        ) as query,
    ):
        rows._report_target(Mock(), target, replicas, metadata)
    assert [call.kwargs["replica"] for call in query.call_args_list] == ["one", "two"]
    assert capsys.readouterr().err.splitlines() == [
        "Target shard 1 (one:9000): 8 rows",
        "Target shard 2 (two:9000): unavailable",
    ]
