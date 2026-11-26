"""Configuration, logging, CLI and health-check entry points."""

from __future__ import annotations

import io
import json
import logging
import sys
from pathlib import Path

import pytest

from mini_redis import cli, healthcheck
from mini_redis.config import ServerConfig, load_config
from mini_redis.logging_config import JsonFormatter, TextFormatter, configure_logging
from mini_redis.server import MiniRedisServer


def test_defaults() -> None:
    cfg = load_config([], env={})
    assert (cfg.host, cfg.port) == ("127.0.0.1", 6379)
    assert cfg.snapshot_path == Path("data") / "dump.json"


def test_env_then_cli_precedence() -> None:
    env = {"MINI_REDIS_PORT": "7000", "MINI_REDIS_HOST": "0.0.0.0", "MINI_REDIS_AOF_ENABLED": "yes"}
    cfg = load_config(["--port", "7001"], env=env)
    assert cfg.port == 7001  # CLI wins
    assert cfg.host == "0.0.0.0"  # from env
    assert cfg.aof_enabled is True


def test_cli_flags() -> None:
    cfg = load_config(
        ["--no-persistence", "--aof", "--aof-fsync", "always", "--max-clients", "5",
         "--data-dir", "/tmp/x", "--client-timeout", "0"],
        env={},
    )  # fmt: skip
    assert cfg.persistence_enabled is False
    assert cfg.aof_fsync == "always"
    assert cfg.max_clients == 5
    assert cfg.data_dir == Path("/tmp/x")
    assert cfg.client_timeout_seconds == 0


@pytest.mark.parametrize(
    "env",
    [
        {"MINI_REDIS_PORT": "not-a-number"},
        {"MINI_REDIS_AOF_ENABLED": "maybe"},
        {"MINI_REDIS_PORT": "70000"},
        {"MINI_REDIS_MAX_CLIENTS": "0"},
        {"MINI_REDIS_AOF_FSYNC": "sometimes"},
        {"MINI_REDIS_CLIENT_TIMEOUT_SECONDS": "-1"},
        {"MINI_REDIS_MAX_REQUEST_BYTES": "10"},
        {"MINI_REDIS_ACTIVE_EXPIRE_INTERVAL_SECONDS": "0"},
    ],
)
def test_invalid_values_rejected(env: dict[str, str]) -> None:
    with pytest.raises(ValueError):
        load_config([], env=env)


def test_cli_reports_config_errors(capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["--max-clients", "0"]) == 2
    assert "configuration error" in capsys.readouterr().err


def test_cli_reports_bind_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    async def fail(_: ServerConfig) -> None:
        raise OSError(98, "Address already in use")

    monkeypatch.setattr(cli, "run_server", fail)
    assert cli.main(["--no-persistence"]) == 1


def _record(**extra: object) -> logging.LogRecord:
    record = logging.LogRecord(
        "mini_redis.test", logging.INFO, __file__, 1, "hello %s", ("x",), None
    )
    record.__dict__.update(extra)
    return record


def test_json_formatter_includes_structured_fields() -> None:
    line = JsonFormatter().format(_record(client="1.2.3.4:5"))
    payload = json.loads(line)
    assert payload["msg"] == "hello x"
    assert payload["client"] == "1.2.3.4:5"
    assert payload["level"] == "INFO"


def test_json_formatter_includes_exceptions() -> None:
    try:
        raise ValueError("boom")
    except ValueError:
        record = logging.LogRecord("t", logging.ERROR, __file__, 1, "x", (), sys.exc_info())
    assert "boom" in json.loads(JsonFormatter().format(record))["exc"]


def test_text_formatter() -> None:
    assert "client=c1" in TextFormatter().format(_record(client="c1"))


def test_configure_logging_installs_one_handler() -> None:
    configure_logging("DEBUG", "json")
    configure_logging("WARNING", "text")
    logger = logging.getLogger("mini_redis")
    assert len(logger.handlers) == 1
    assert logger.level == logging.WARNING
    logger.propagate = True  # restore for other tests using caplog


async def test_healthcheck(server: MiniRedisServer) -> None:
    assert await healthcheck.check("127.0.0.1", server.port, 2.0) is True
    assert await healthcheck.check("127.0.0.1", 1, 0.5) is False


def test_healthcheck_main_reports_unhealthy(capsys: pytest.CaptureFixture[str]) -> None:
    assert healthcheck.main(["--port", "1", "--timeout", "0.5"]) == 1
    assert "unhealthy" in capsys.readouterr().out


def test_text_formatter_without_extras() -> None:
    out = TextFormatter().format(_record())
    assert out.endswith("mini_redis.test: hello x")
    assert isinstance(io.StringIO(out).read(), str)
