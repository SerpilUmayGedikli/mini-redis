"""Server configuration.

Values are resolved with the precedence ``CLI flag > environment variable >
default``. Environment variables use the ``MINI_REDIS_`` prefix, e.g.
``MINI_REDIS_PORT=6380``. This makes the same image configurable from
``docker-compose.yml`` and from the command line.
"""

from __future__ import annotations

import argparse
import os
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, fields
from pathlib import Path

ENV_PREFIX = "MINI_REDIS_"
FSYNC_POLICIES = ("always", "everysec", "no")
LOG_FORMATS = ("text", "json")


@dataclass(frozen=True, slots=True)
class ServerConfig:
    """Immutable runtime configuration for one server instance."""

    host: str = "127.0.0.1"
    port: int = 6379

    # Persistence
    data_dir: Path = Path("data")
    snapshot_filename: str = "dump.json"
    persistence_enabled: bool = True
    save_interval_seconds: float = 60.0  # 0 disables automatic snapshots
    save_min_changes: int = 1
    save_on_shutdown: bool = True
    strict_snapshot_load: bool = False  # refuse to start on a corrupt snapshot
    aof_enabled: bool = False
    aof_fsync: str = "everysec"

    # Connection safeguards
    max_clients: int = 1000
    client_timeout_seconds: float = 300.0  # 0 disables the idle timeout
    max_request_bytes: int = 16 * 1024 * 1024
    max_array_length: int = 1024 * 1024
    max_nesting_depth: int = 8
    shutdown_grace_seconds: float = 5.0

    # Expiration
    active_expire_interval_seconds: float = 0.1
    active_expire_max_keys: int = 1000

    # Logging
    log_level: str = "INFO"
    log_format: str = "text"

    def __post_init__(self) -> None:
        if not 0 <= self.port <= 65535:
            raise ValueError(f"port must be between 0 and 65535, got {self.port}")
        if self.max_clients < 1:
            raise ValueError("max_clients must be at least 1")
        if self.max_request_bytes < 1024:
            raise ValueError("max_request_bytes must be at least 1024")
        if self.max_array_length < 1:
            raise ValueError("max_array_length must be at least 1")
        if self.max_nesting_depth < 1:
            raise ValueError("max_nesting_depth must be at least 1")
        if self.aof_fsync not in FSYNC_POLICIES:
            raise ValueError(f"aof_fsync must be one of {FSYNC_POLICIES}")
        if self.log_format not in LOG_FORMATS:
            raise ValueError(f"log_format must be one of {LOG_FORMATS}")
        for name in (
            "save_interval_seconds",
            "client_timeout_seconds",
            "shutdown_grace_seconds",
        ):
            if getattr(self, name) < 0:
                raise ValueError(f"{name} must not be negative")
        if self.active_expire_interval_seconds <= 0:
            raise ValueError("active_expire_interval_seconds must be positive")
        if self.active_expire_max_keys < 1:
            raise ValueError("active_expire_max_keys must be at least 1")

    @property
    def snapshot_path(self) -> Path:
        return self.data_dir / self.snapshot_filename


def _parse_bool(raw: str) -> bool:
    value = raw.strip().lower()
    if value in ("1", "true", "yes", "on"):
        return True
    if value in ("0", "false", "no", "off"):
        return False
    raise ValueError(f"invalid boolean value: {raw!r}")


def _convert(field_type: object, raw: str) -> object:
    if field_type in (bool, "bool"):
        return _parse_bool(raw)
    if field_type in (int, "int"):
        return int(raw)
    if field_type in (float, "float"):
        return float(raw)
    if field_type in (Path, "Path"):
        return Path(raw)
    return raw


def _env_overrides(env: Mapping[str, str]) -> dict[str, object]:
    overrides: dict[str, object] = {}
    for f in fields(ServerConfig):
        key = ENV_PREFIX + f.name.upper()
        if key in env:
            try:
                overrides[f.name] = _convert(f.type, env[key])
            except ValueError as exc:
                raise ValueError(f"invalid value for {key}: {exc}") from exc
    return overrides


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="mini-redis",
        description="A Redis-inspired in-memory key-value server (educational).",
    )
    add = parser.add_argument
    add("--host", help="interface to bind (default 127.0.0.1)")
    add("--port", type=int, help="TCP port (default 6379, 0 = random)")
    add("--data-dir", type=Path, help="directory for snapshot/AOF files")
    add("--snapshot-filename", help="snapshot file name (default dump.json)")
    add(
        "--no-persistence",
        dest="persistence_enabled",
        action="store_const",
        const=False,
        help="disable snapshots, AOF and SAVE",
    )
    add("--save-interval", dest="save_interval_seconds", type=float)
    add("--save-min-changes", type=int)
    add(
        "--no-save-on-shutdown",
        dest="save_on_shutdown",
        action="store_const",
        const=False,
    )
    add(
        "--strict-snapshot-load",
        action="store_const",
        const=True,
        help="exit instead of quarantining a corrupted snapshot",
    )
    add("--aof", dest="aof_enabled", action="store_const", const=True)
    add("--aof-fsync", choices=FSYNC_POLICIES)
    add("--max-clients", type=int)
    add("--client-timeout", dest="client_timeout_seconds", type=float)
    add("--max-request-bytes", type=int)
    add("--log-level", choices=("DEBUG", "INFO", "WARNING", "ERROR"))
    add("--log-format", choices=LOG_FORMATS)
    return parser


def load_config(
    argv: Sequence[str] | None = None, env: Mapping[str, str] | None = None
) -> ServerConfig:
    """Build a :class:`ServerConfig` from CLI arguments and the environment."""
    values = _env_overrides(os.environ if env is None else env)
    args = _build_arg_parser().parse_args(argv)
    values.update({k: v for k, v in vars(args).items() if v is not None})
    return ServerConfig(**values)  # type: ignore[arg-type]
