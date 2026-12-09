"""Run with uv run pytest tests/integration/test_reshard_partitions.py on Linux with Docker."""

import json
import os
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from threading import Barrier
from unittest.mock import patch
from uuid import uuid4

import docker
import pytest
from click import Command, Context
from kazoo.client import KazooClient
from kazoo.exceptions import ConnectionLoss
from tenacity import Retrying, stop_after_delay, wait_fixed

from ch_tools.chadmin.internal.reshard_partitions import (
    Operation,
    PartitionMoveError,
    reshard_partition,
)
from ch_tools.chadmin.internal.reshard_planner import reshard_partitions
from ch_tools.common import logging
from ch_tools.common.clickhouse.client import ClickhouseClient
from ch_tools.common.clickhouse.config.clickhouse import ClickhousePort


@pytest.fixture(scope="module")
def cluster(
    tmp_path_factory: pytest.TempPathFactory,
    request: pytest.FixtureRequest,
) -> Iterator[tuple[Context, list[str]]]:
    image = "clickhouse/clickhouse-server:" + os.getenv(
        "CLICKHOUSE_VERSION", "26.3.12.3"
    )
    directory = tmp_path_factory.mktemp("partitions")
    docker_client = docker.from_env()
    with ExitStack() as cleanup:
        cleanup.enter_context(
            patch.dict(logging.logger_config, module="partition-test")
        )
        cleanup.callback(docker_client.close)
        try:
            docker_client.images.get(image)
        except docker.errors.ImageNotFound:
            docker_client.images.pull(image)
        network = docker_client.networks.create(
            "reshard-partitions-" + uuid4().hex, internal=True
        )
        cleanup.callback(network.remove)
        hosts = []
        for node_id, shard in enumerate((1, 2, 2), 1):
            config = directory / str(node_id)
            config.mkdir()
            node = docker_client.containers.run(
                image,
                network=network.name,
                detach=True,
                nano_cpus=2_000_000_000,
                mem_limit="3g",
                environment={"CLICKHOUSE_SKIP_USER_SETUP": "1"},
                volumes={str(config): {"bind": "/test-config", "mode": "ro"}},
                entrypoint=["bash", "-ec"],
                command=[
                    "until test -f /test-config/node.xml; do sleep 0.1; done; "
                    "cp /test-config/node.xml /etc/clickhouse-server/config.d/reshard.xml; exec /entrypoint.sh"
                ],
            )
            cleanup.callback(node.remove, force=True, v=True)
            node.reload()
            hosts.append(
                node.attrs["NetworkSettings"]["Networks"][network.name]["IPAddress"]
            )

        for node_id, shard in enumerate((1, 2, 2), 1):
            keeper = (
                f"""<keeper_server><tcp_port>9181</tcp_port><server_id>1</server_id>
              <log_storage_path>/var/lib/clickhouse/keeper/log</log_storage_path>
              <snapshot_storage_path>/var/lib/clickhouse/keeper/snapshot</snapshot_storage_path>
              <raft_configuration><server><id>1</id><hostname>{hosts[0]}</hostname><port>9234</port>
              </server></raft_configuration></keeper_server>"""
                if node_id == 1
                else ""
            )
            replicas = [
                f"<replica><host>{host}</host><port>9000</port></replica>"
                for host in hosts
            ]
            topology = (
                f"<shard>{replicas[0]}</shard><shard>{replicas[1]}{replicas[2]}</shard>"
            )
            part_log = (
                '<part_log remove="1"/>'
                if getattr(request, "param", "") == "no_part_log"
                else "<part_log><flush_interval_milliseconds>600000</flush_interval_milliseconds></part_log>"
            )
            path: Path = directory / str(node_id) / "config.tmp"
            path.write_text(
                f"""<clickhouse>{keeper}{part_log}
                <query_log><flush_interval_milliseconds>600000</flush_interval_milliseconds></query_log>
                <interserver_http_host>{hosts[node_id-1]}</interserver_http_host>
                <listen_host replace="1">0.0.0.0</listen_host>
                <background_schedule_pool_size>16</background_schedule_pool_size>
                <zookeeper><node><host>{hosts[0]}</host><port>9181</port></node></zookeeper>
                <macros><shard>{shard}</shard><replica>r{node_id}</replica></macros>
                <storage_configuration><disks><other><path>/var/lib/clickhouse/disks/other/</path></other></disks>
                <policies><multi><volumes><both><disk>default</disk><disk>other</disk></both></volumes></multi></policies></storage_configuration>
                <remote_servers><test>{topology}</test></remote_servers></clickhouse>"""
            )
            path.rename(path.with_name("node.xml"))

        client = ClickhouseClient(
            host=hosts[0], insecure=True, ports={ClickhousePort.HTTP: 8123}, timeout=30
        )
        for host in hosts:
            Retrying(stop=stop_after_delay(60), wait=wait_fixed(0.5), reraise=True)(
                client.query, "SELECT 1", host=host
            )
        zk = KazooClient(hosts=f"{hosts[0]}:9181")
        cleanup.callback(zk.close)
        cleanup.callback(zk.stop)
        zk.start(timeout=20)
        yield Context(Command("test"), obj={"chcli": client, "zk_client": zk}), hosts


def test_move_and_recover(cluster: tuple[Context, list[str]]) -> None:
    ctx, hosts = cluster
    client = ctx.obj["chcli"]
    for node_id, host in enumerate(hosts, 1):
        shard = 1 if node_id == 1 else 2
        client.query(
            f"CREATE TABLE t (p UInt32, n UInt32) ENGINE=ReplicatedMergeTree('/test/{shard}/t','r{node_id}') PARTITION BY p ORDER BY tuple() COMMENT 'closed partitions'",
            host=host,
        )
        client.query("SYSTEM STOP MERGES t", host=host)
    client.query("CREATE TABLE d AS t ENGINE=Distributed(test, default, t, n)")

    def move(part: int, dry: bool = False) -> dict:
        return reshard_partition(
            ctx,
            cluster="test",
            table="default.t",
            from_shard=1,
            to_shard=2,
            partition_id=str(part),
            dry_run=dry,
        )

    def rows(part: int) -> list[int]:
        return [
            int(client.query(f"SELECT count() FROM t WHERE p={part}", host=host))
            for host in hosts[:2]
        ]

    for part in range(1, 9):
        for n in (10, 20):
            client.query(f"INSERT INTO t VALUES ({part},{n})")
    # Older ClickHouse versions only record NewPart for user tables.
    client.query("INSERT INTO t VALUES (0,0)", host=hosts[1])
    client.query("SYSTEM SYNC REPLICA t")

    plan = move(1, dry=True)
    assert plan["status"] == "ready", plan
    assert (plan["source"]["parts"], plan["source"]["rows"]) == (2, 2)
    assert 0 < plan["source"]["bytes"] < plan["destination_available_bytes"]
    assert ctx.obj["zk_client"].exists(plan["operation_path"]) is None
    assert rows(1) == [2, 0]
    assert move(1)["status"] == "moved"
    assert rows(1) == [0, 2]
    assert client.query("SELECT count() FROM t WHERE p=1", host=hosts[2]) == "2"

    run_query = client.query

    def interrupt_after_attach(query: str, **kwargs: object) -> object:
        result = run_query(query, **kwargs)
        if " ATTACH PARTITION " in query:
            raise ConnectionError("lost ATTACH response")
        return result

    resume_path = move(2, dry=True)["operation_path"]
    for part in (2, 3, 5, 6):
        with (
            patch.object(client, "query", side_effect=interrupt_after_attach),
            pytest.raises(ConnectionError, match="lost ATTACH"),
        ):
            move(part)
        assert rows(part) == [2, 2]
        run_query("SYSTEM SYNC REPLICA t LIGHTWEIGHT", host=hosts[2])
        assert int(run_query(f"SELECT count() FROM d WHERE p={part}")) == 4

        if part == 2:
            raw, _ = ctx.obj["zk_client"].get(resume_path)
            token = json.loads(raw)["token"]
            assert (
                run_query(
                    f"SELECT count() FROM system.query_log WHERE log_comment='{token}'",
                    host=hosts[1],
                )
                == "0"
            )
            assert move(2, dry=True)["status"] == "ready to resume"

    assert rows(2) == [2, 2]
    assert move(2)["status"] == "moved"
    assert rows(2) == [0, 2]
    # Reattach the exact same bytes outside the operation. Only provenance differs.
    run_query(
        "ALTER TABLE t DROP PARTITION ID '6' SETTINGS alter_sync=2", host=hosts[1]
    )
    run_query("ALTER TABLE t FETCH PARTITION ID '6' FROM '/test/1/t'", host=hosts[1])
    run_query("ALTER TABLE t ATTACH PARTITION ID '6'", host=hosts[1])
    with pytest.raises(PartitionMoveError, match="Cannot prove"):
        move(6)
    assert rows(6) == [2, 2]

    # Two independent retries have verified the same copy. Only one may issue DROP.
    save = Operation.save
    barrier = Barrier(2, timeout=20)

    def simultaneous_claim(op: Operation, phase: str) -> None:
        if phase == "dropping":
            barrier.wait()
        save(op, phase)

    with (
        patch.object(Operation, "save", simultaneous_claim),
        ThreadPoolExecutor(2) as pool,
    ):
        futures = [pool.submit(move, 5) for _ in range(2)]
        errors = [future.exception() for future in futures if future.exception()]
        assert len(errors) == 1 and "Another worker" in str(errors[0])
        assert [f.result()["status"] for f in futures if not f.exception()] == ["moved"]
    assert rows(5) == [0, 2]

    # A committed reservation with a lost reply precedes the exclusive FETCH claim.
    def lose_prepared_reply(op: Operation, phase: str) -> None:
        save(op, phase)
        if phase == "prepared":
            raise ConnectionLoss("lost reservation reply")

    with (
        patch.object(Operation, "save", lose_prepared_reply),
        pytest.raises(PartitionMoveError, match="lost reservation"),
    ):
        move(7)
    assert rows(7) == [2, 0]
    plan = move(7, dry=True)
    assert plan["status"] == "ready"
    with pytest.raises(PartitionMoveError, match="already reserved"):
        Operation.load(
            ctx.obj["zk_client"],
            plan["operation_path"],
            plan["operation_path"] + "-unrelated",
        )
    assert move(7)["status"] == "moved"
    assert rows(7) == [0, 2]

    # Reusing a logical table name on disjoint replication paths must not pick up its other reservation.
    with (
        patch.object(Operation, "save", lose_prepared_reply),
        pytest.raises(PartitionMoveError),
    ):
        move(8)
    for node_id, host in enumerate(hosts, 1):
        shard = 1 if node_id == 1 else 2
        run_query(
            f"CREATE TABLE other AS t ENGINE=ReplicatedMergeTree('/other/{shard}/t','r{node_id}') "
            "PARTITION BY p ORDER BY tuple()",
            host=host,
        )
        run_query("EXCHANGE TABLES t AND other", host=host)
    run_query("INSERT INTO t VALUES (8,30)")
    run_query("SYSTEM SYNC REPLICA t")
    assert move(8)["status"] == "moved"
    for host in hosts:
        run_query("EXCHANGE TABLES t AND other", host=host)
        run_query("SYSTEM SYNC REPLICA t", host=host)
    assert move(8)["status"] == "moved"

    # Replace one destination value while preserving row count.
    for host in hosts[1:]:
        run_query("SYSTEM START MERGES t", host=host)
    run_query(
        "ALTER TABLE t UPDATE n=21 WHERE p=3 AND n=20 SETTINGS mutations_sync=2",
        host=hosts[1],
    )
    with pytest.raises(PartitionMoveError, match="checksums"):
        move(3)
    assert rows(3) == [2, 2]
    assert (
        run_query("SELECT groupArray(n) FROM (SELECT n FROM t WHERE p=3 ORDER BY n)")
        == "[10,20]"
    )

    for n in (10, 20):
        run_query(f"INSERT INTO t VALUES (4,{n})", host=hosts[1])
    with pytest.raises(PartitionMoveError, match="unknown origin"):
        move(4)
    assert rows(4) == [2, 2]

    run_query("ALTER TABLE t MODIFY COMMENT 'different definition'", host=hosts[1])
    plan = move(4, dry=True)
    assert plan["status"] == "blocked" and "Incompatible" in plan["reason"]
    assert plan["source"]["rows"] == plan["destination"]["rows"] == 2


def test_planned_drain(cluster: tuple[Context, list[str]]) -> None:
    ctx, hosts = cluster
    client = ctx.obj["chcli"]
    for index, host in enumerate(hosts):
        shard = 1 if index == 0 else 2
        client.query(
            f"CREATE TABLE drained (p UInt32) ENGINE=ReplicatedMergeTree('/drained/{shard}','r{index}') PARTITION BY p ORDER BY p",
            host=host,
        )
    client.query("INSERT INTO drained VALUES (1),(2)")
    client.query("INSERT INTO drained VALUES (2)", host=hosts[1])
    for host in hosts:
        client.query("SYSTEM SYNC REPLICA drained", host=host)

    def drain(dry: bool) -> dict:
        return reshard_partitions(
            ctx, "test", "default.drained", None, None, None, 1, dry
        )

    assert drain(True)["remaining"] == ["2"]
    with pytest.raises(PartitionMoveError, match="Drain plan"):
        drain(False)
    assert client.query("SELECT count() FROM drained") == "2"
    client.query(
        "ALTER TABLE drained DROP PARTITION 2 SETTINGS alter_sync=2", host=hosts[1]
    )
    assert drain(True)["after"][1] == 0
    assert drain(False)["status"] == "ready"
    assert client.query("SELECT count() FROM drained") == "0"
    assert client.query("SELECT sum(p) FROM drained", host=hosts[2]) == "3"


def test_unsupported_storage(cluster: tuple[Context, list[str]]) -> None:
    ctx, hosts = cluster
    client = ctx.obj["chcli"]
    for host in hosts:
        client.query(
            "CREATE TABLE multi (n UInt32) ENGINE=ReplicatedMergeTree('/test/{shard}/multi','{replica}') "
            "PARTITION BY n ORDER BY n SETTINGS storage_policy='multi'",
            host=host,
        )
    client.query("INSERT INTO multi VALUES (1)")
    for host in hosts:
        client.query("SYSTEM SYNC REPLICA multi", host=host)
    plan = reshard_partition(
        ctx,
        cluster="test",
        table="default.multi",
        from_shard=1,
        to_shard=2,
        partition_id="1",
        dry_run=True,
    )
    assert plan["status"] == "blocked" and "local disk" in plan["reason"], plan
    assert plan["destination_available_bytes"] is None
    assert plan["source"]["rows"] == 1
    assert ctx.obj["zk_client"].exists(plan["operation_path"]) is None


@pytest.mark.parametrize("cluster", ["no_part_log"], indirect=True)
def test_inactive_part_log(cluster: tuple[Context, list[str]]) -> None:
    ctx, hosts = cluster
    client = ctx.obj["chcli"]
    for host in hosts:
        client.query(
            "CREATE TABLE t (p UInt32) ENGINE=ReplicatedMergeTree('/logtest/{shard}/t','{replica}') PARTITION BY p ORDER BY p",
            host=host,
        )
    # A previously enabled part_log can remain queryable after logging is disabled.
    client.query(
        "CREATE TABLE system.part_log (query_id String, table_uuid UUID, part_name String, "
        "database String, table String, event_type String, error UInt16, event_time_microseconds DateTime64(6)) ENGINE=Memory",
        host=hosts[1],
    )
    client.query(
        "INSERT INTO system.part_log (event_type, event_time_microseconds) VALUES ('NewPart', '2000-01-01 00:00:00')",
        host=hosts[1],
    )
    client.query("INSERT INTO t VALUES (1)")
    kwargs: dict = dict(
        cluster="test", table="default.t", from_shard=1, to_shard=2, partition_id="1"
    )
    plan = reshard_partition(ctx, **kwargs, dry_run=True)
    assert plan["status"] == "blocked" and "provenance events" in plan["reason"], plan
    with pytest.raises(PartitionMoveError, match="provenance events"):
        reshard_partition(ctx, **kwargs, dry_run=False)
    assert ctx.obj["zk_client"].exists(plan["operation_path"]) is None
    assert client.query("SELECT count() FROM t", host=hosts[1]) == "0"
