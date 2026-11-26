"""Allow ``python -m mini_redis``."""

import sys

from mini_redis.cli import main

sys.exit(main())
