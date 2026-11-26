"""Command-line entry point: ``python -m mini_redis`` or ``mini-redis``."""

from __future__ import annotations

import asyncio
import logging
import sys
from collections.abc import Sequence

from mini_redis.config import load_config
from mini_redis.exceptions import PersistenceError
from mini_redis.logging_config import configure_logging
from mini_redis.server import run_server

log = logging.getLogger("mini_redis")


def main(argv: Sequence[str] | None = None) -> int:
    try:
        config = load_config(argv)
    except ValueError as exc:
        print(f"mini-redis: configuration error: {exc}", file=sys.stderr)
        return 2
    configure_logging(config.log_level, config.log_format)
    try:
        asyncio.run(run_server(config))
    except PersistenceError as exc:
        log.critical("cannot start: %s", exc)
        return 1
    except OSError as exc:
        log.critical("cannot start: %s", exc)
        return 1
    except KeyboardInterrupt:  # signal handlers unavailable on this platform
        pass
    return 0
