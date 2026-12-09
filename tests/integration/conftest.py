"""Isolated ClickHouse/Keeper cluster shared by the resharding integration tests."""

import os
from collections.abc import Iterator
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import docker
import pytest
from click import Command, Context
from kazoo.client import KazooClient
from tenacity import Retrying, stop_after_delay, wait_fixed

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
                f"<shard><internal_replication>true</internal_replication><weight>2</weight>{replicas[0]}</shard>"
                f"<shard><internal_replication>true</internal_replication>{replicas[1]}{replicas[2]}</shard>"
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
                <remote_servers><test>{topology}</test><sources><shard>{replicas[0]}</shard><shard>{replicas[1]}</shard></sources></remote_servers></clickhouse>"""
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
