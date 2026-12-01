import importlib
import subprocess
from contextlib import nullcontext
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from tenacity import wait_none


@pytest.fixture
def environment(monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1]))
    # Importing the integration helpers must not connect to a real Docker daemon.
    with patch("docker.from_env"):
        env_control = importlib.import_module("env_control")
    monkeypatch.setattr(
        env_control.compose.shutdown_containers.retry, "wait", wait_none()
    )
    monkeypatch.setattr(env_control.docker, "DOCKER_API", MagicMock())
    monkeypatch.setattr(env_control.compose.subprocess, "check_call", MagicMock())
    monkeypatch.setitem(env_control.logging.logger_config, "module", "test")
    return env_control


@pytest.mark.parametrize("failures", [0, 1, 3])
def test_restart_after_successful_cleanup(
    environment: ModuleType, failures: int
) -> None:
    failed = subprocess.CompletedProcess(
        ["docker", "compose"],
        1,
        stderr="tried to kill container, but did not receive an exit event\n",
    )
    success = subprocess.CompletedProcess(["docker", "compose"], 0, stderr="")
    context = SimpleNamespace(
        initialized=True, conf={"staging_dir": "staging", "network_name": "test"}
    )
    with patch.object(
        environment.compose.subprocess,
        "run",
        side_effect=[failed] * failures + [success],
    ) as run:
        environment.restart(context)
    assert run.call_count == failures + 1
    assert all(
        call.args[0][-2:] == ["down", "--volumes"] for call in run.call_args_list
    )
    environment.compose.subprocess.check_call.assert_called_once()
    assert environment.compose.subprocess.check_call.call_args.args[0][-2:] == [
        "up",
        "-d",
    ]


@pytest.mark.parametrize(
    "stage,error,attempts",
    [
        ("restart", "did not receive an exit event", 4),
        ("restart", "permission denied", 1),
        ("stop", "did not receive an exit event", 4),
        ("stop", "permission denied", 1),
    ],
)
def test_cleanup_failure(
    environment: ModuleType,
    stage: str,
    error: str,
    attempts: int,
    capsys: pytest.CaptureFixture[str],
) -> None:
    failed = subprocess.CompletedProcess(["docker", "compose"], 1, stderr=error)
    context = SimpleNamespace(
        initialized=True, conf={"staging_dir": "staging", "network_name": "test"}
    )
    with patch.object(
        environment.compose.subprocess, "run", return_value=failed
    ) as run:
        expected = (
            pytest.raises(subprocess.CalledProcessError)
            if stage == "restart"
            else nullcontext()
        )
        with expected as exc:
            getattr(environment, stage)(context)
    if exc is not None:
        assert exc.value.stderr == error
    assert run.call_count == attempts
    assert error in capsys.readouterr().err
    assert environment.docker.DOCKER_API.networks.list.call_count == (stage == "stop")
    environment.compose.subprocess.check_call.assert_not_called()
