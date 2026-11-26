"""Runtime counters exposed through the INFO command."""

from __future__ import annotations

import time
from dataclasses import dataclass, field


@dataclass(slots=True)
class ServerStats:
    """Mutable counters owned by one server instance (no globals)."""

    started_at: float = field(default_factory=time.monotonic)
    connected_clients: int = 0
    total_connections_received: int = 0
    rejected_connections: int = 0
    total_commands_processed: int = 0
    protocol_errors: int = 0
    timed_out_clients: int = 0

    @property
    def uptime_seconds(self) -> int:
        return int(time.monotonic() - self.started_at)
