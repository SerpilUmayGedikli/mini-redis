"""Convenience launcher: ``python main.py [options]`` (see ``--help``)."""

import sys

from mini_redis.cli import main

if __name__ == "__main__":
    sys.exit(main())
