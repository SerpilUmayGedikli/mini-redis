"""Health probe: exits 0 if the server answers PING with PONG.

Usage: ``python -m mini_redis.healthcheck [--host H] [--port P]``. Used by the
Docker ``HEALTHCHECK`` because the slim image does not ship ``redis-cli``.
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from collections.abc import Sequence

from mini_redis.client import AsyncClient
from mini_redis.protocol import PONG


async def check(host: str, port: int, timeout: float) -> bool:
    try:
        async with asyncio.timeout(timeout):
            async with await AsyncClient.connect(host, port, timeout) as client:
                return await client.execute("PING") == PONG
    except (OSError, TimeoutError):
        return False


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=6379)
    parser.add_argument("--timeout", type=float, default=2.0)
    args = parser.parse_args(argv)
    healthy = asyncio.run(check(args.host, args.port, args.timeout))
    print("healthy" if healthy else "unhealthy")
    return 0 if healthy else 1


if __name__ == "__main__":
    sys.exit(main())
