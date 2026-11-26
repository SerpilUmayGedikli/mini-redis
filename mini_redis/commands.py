"""Command table, argument validation and Redis-like reply semantics.

Every command is described by a :class:`CommandSpec` with a Redis-style
*arity* (a positive number is an exact argument count including the command
name; a negative number ``-N`` means "at least N"). Handlers are small
functions that validate arguments, call the storage engine and return a RESP
value. They never touch sockets, which keeps them easy to test.

Atomicity: handlers are synchronous (except SAVE, which only awaits after
taking its point-in-time copy), so each command runs from start to finish on
the event loop without any other command interleaving.
"""

from __future__ import annotations

import platform
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any

from mini_redis import __version__
from mini_redis.exceptions import CommandError, PersistenceError
from mini_redis.persistence import PersistenceManager
from mini_redis.protocol import OK, PONG, ErrorReply, RespValue, SimpleString
from mini_redis.stats import ServerStats
from mini_redis.storage import INT64_MAX, Storage, parse_int64

KeyFn = Callable[[list[bytes]], Sequence[bytes]]
Handler = Callable[[list[bytes]], Any]

SYNTAX_ERROR = "ERR syntax error"
_MAX_EXPIRE_SECONDS = INT64_MAX // 1000 // 2  # keeps deadlines far from overflow


def _first_key(args: list[bytes]) -> Sequence[bytes]:
    return args[1:2]


def _all_keys(args: list[bytes]) -> Sequence[bytes]:
    return args[1:]


def _pair_keys(args: list[bytes]) -> Sequence[bytes]:
    return args[1::2]


@dataclass(frozen=True, slots=True)
class CommandSpec:
    name: str
    handler: Handler
    arity: int
    write: bool = False
    key_fn: KeyFn | None = None
    is_async: bool = False

    def arity_ok(self, argc: int) -> bool:
        return argc == self.arity if self.arity > 0 else argc >= -self.arity


def printable(raw: bytes, limit: int = 64) -> str:
    """Safe, bounded representation of client input for error messages."""
    text = raw[:limit].decode("utf-8", "replace")
    return "".join(ch if ch.isprintable() else "?" for ch in text)


def _expire_ms(raw: bytes, unit_ms: int, command: str) -> int:
    amount = parse_int64(raw)
    if abs(amount) * unit_ms > _MAX_EXPIRE_SECONDS * 1000:
        raise CommandError(f"ERR invalid expire time in '{command}' command")
    return amount * unit_ms


class CommandProcessor:
    """Dispatches parsed commands to handlers."""

    def __init__(
        self,
        storage: Storage,
        *,
        persistence: PersistenceManager | None = None,
        stats: ServerStats | None = None,
        port: int = 0,
    ) -> None:
        self._storage = storage
        self._persistence = persistence
        self._stats = stats if stats is not None else ServerStats()
        self.port = port
        self._commands = self._build_table()

    def _build_table(self) -> dict[bytes, CommandSpec]:
        specs = [
            CommandSpec("PING", self._ping, -1),
            CommandSpec("ECHO", self._echo, 2),
            CommandSpec("SET", self._set, -3, write=True, key_fn=_first_key),
            CommandSpec("GET", self._get, 2),
            CommandSpec("DEL", self._del, -2, write=True, key_fn=_all_keys),
            CommandSpec("EXISTS", self._exists, -2),
            CommandSpec("EXPIRE", self._expire, 3, write=True, key_fn=_first_key),
            CommandSpec("PEXPIRE", self._pexpire, 3, write=True, key_fn=_first_key),
            CommandSpec("TTL", self._ttl, 2),
            CommandSpec("PTTL", self._pttl, 2),
            CommandSpec("PERSIST", self._persist, 2, write=True, key_fn=_first_key),
            CommandSpec("INCR", self._incr, 2, write=True, key_fn=_first_key),
            CommandSpec("DECR", self._decr, 2, write=True, key_fn=_first_key),
            CommandSpec("INCRBY", self._incrby, 3, write=True, key_fn=_first_key),
            CommandSpec("DECRBY", self._decrby, 3, write=True, key_fn=_first_key),
            CommandSpec("MSET", self._mset, -3, write=True, key_fn=_pair_keys),
            CommandSpec("MGET", self._mget, -2),
            CommandSpec("TYPE", self._type, 2),
            CommandSpec("DBSIZE", self._dbsize, 1),
            CommandSpec("FLUSHDB", self._flushdb, -1, write=True),
            CommandSpec("SAVE", self._save, 1, is_async=True),
            CommandSpec("INFO", self._info, -1),
            CommandSpec("COMMAND", self._command, -1),
        ]
        return {spec.name.encode(): spec for spec in specs}

    @property
    def command_names(self) -> list[str]:
        return sorted(spec.name for spec in self._commands.values())

    async def execute(self, args: list[bytes]) -> RespValue:
        """Run one command and return its RESP reply (errors are replies too)."""
        self._stats.total_commands_processed += 1
        spec = self._commands.get(args[0].upper())
        if spec is None:
            return ErrorReply(f"ERR unknown command '{printable(args[0])}'")
        if not spec.arity_ok(len(args)):
            return ErrorReply(f"ERR wrong number of arguments for '{spec.name.lower()}' command")
        try:
            if spec.is_async:
                result: RespValue = await spec.handler(args)
            else:
                result = spec.handler(args)
        except CommandError as exc:
            return ErrorReply(str(exc))
        if spec.write:
            self._log_write(spec, args)
        return result

    def _log_write(self, spec: CommandSpec, args: list[bytes]) -> None:
        aof = self._persistence.aof if self._persistence is not None else None
        if aof is None:
            return
        if spec.key_fn is None:
            aof.record_flush()
        else:
            aof.record_keys(self._storage, spec.key_fn(args))

    # ---------------------------------------------------------- connection
    def _ping(self, args: list[bytes]) -> RespValue:
        if len(args) > 2:
            raise CommandError("ERR wrong number of arguments for 'ping' command")
        return PONG if len(args) == 1 else args[1]

    def _echo(self, args: list[bytes]) -> RespValue:
        return args[1]

    # ---------------------------------------------------------- strings
    def _set(self, args: list[bytes]) -> RespValue:
        key, value = args[1], args[2]
        nx = xx = keep_ttl = False
        ttl_ms: int | None = None
        i = 3
        while i < len(args):
            option = args[i].upper()
            has_next = i + 1 < len(args)
            if option == b"NX" and not xx:
                nx = True
            elif option == b"XX" and not nx:
                xx = True
            elif option in (b"EX", b"PX") and ttl_ms is None and not keep_ttl and has_next:
                unit = 1000 if option == b"EX" else 1
                ttl_ms = _expire_ms(args[i + 1], unit, "set")
                if ttl_ms <= 0:
                    raise CommandError("ERR invalid expire time in 'set' command")
                i += 1
            elif option == b"KEEPTTL" and ttl_ms is None:
                keep_ttl = True
            else:
                raise CommandError(SYNTAX_ERROR)
            i += 1
        stored = self._storage.set(
            key, value, ttl_ms=ttl_ms, only_if_missing=nx, only_if_exists=xx, keep_ttl=keep_ttl
        )
        return OK if stored else None

    def _get(self, args: list[bytes]) -> RespValue:
        return self._storage.get(args[1])

    def _mset(self, args: list[bytes]) -> RespValue:
        if len(args) % 2 == 0:
            raise CommandError("ERR wrong number of arguments for 'mset' command")
        self._storage.set_many(zip(args[1::2], args[2::2], strict=True))
        return OK

    def _mget(self, args: list[bytes]) -> RespValue:
        return [self._storage.get(key) for key in args[1:]]

    def _incr(self, args: list[bytes]) -> RespValue:
        return self._storage.incr_by(args[1], 1)

    def _decr(self, args: list[bytes]) -> RespValue:
        return self._storage.incr_by(args[1], -1)

    def _incrby(self, args: list[bytes]) -> RespValue:
        return self._storage.incr_by(args[1], parse_int64(args[2]))

    def _decrby(self, args: list[bytes]) -> RespValue:
        delta = parse_int64(args[2])
        if delta == -(2**63):  # negating it would overflow int64
            raise CommandError("ERR decrement would overflow")
        return self._storage.incr_by(args[1], -delta)

    # ---------------------------------------------------------- keyspace
    def _del(self, args: list[bytes]) -> RespValue:
        return self._storage.delete(args[1:])

    def _exists(self, args: list[bytes]) -> RespValue:
        return self._storage.exists(args[1:])

    def _type(self, args: list[bytes]) -> RespValue:
        return SimpleString(self._storage.key_type(args[1]))

    def _dbsize(self, args: list[bytes]) -> RespValue:
        return self._storage.dbsize()

    def _flushdb(self, args: list[bytes]) -> RespValue:
        if len(args) > 2 or (len(args) == 2 and args[1].upper() not in (b"ASYNC", b"SYNC")):
            raise CommandError(SYNTAX_ERROR)
        self._storage.flush()
        return OK

    # ---------------------------------------------------------- expiration
    def _expire(self, args: list[bytes]) -> RespValue:
        return int(self._storage.expire(args[1], _expire_ms(args[2], 1000, "expire")))

    def _pexpire(self, args: list[bytes]) -> RespValue:
        return int(self._storage.expire(args[1], _expire_ms(args[2], 1, "pexpire")))

    def _ttl(self, args: list[bytes]) -> RespValue:
        ms = self._storage.ttl_ms(args[1])
        return ms if ms < 0 else (ms + 500) // 1000  # Redis rounds to nearest

    def _pttl(self, args: list[bytes]) -> RespValue:
        return self._storage.ttl_ms(args[1])

    def _persist(self, args: list[bytes]) -> RespValue:
        return int(self._storage.persist(args[1]))

    # ---------------------------------------------------------- server
    async def _save(self, args: list[bytes]) -> RespValue:
        if self._persistence is None:
            raise CommandError("ERR persistence is disabled on this server")
        try:
            await self._persistence.save()
        except PersistenceError as exc:
            # Details (paths, errno) go to the server log, not to the client.
            raise CommandError("ERR snapshot failed, check the server logs") from exc
        return OK

    def _command(self, args: list[bytes]) -> RespValue:
        """Minimal COMMAND support: COUNT, otherwise an empty reply.

        Interactive redis-cli calls ``COMMAND DOCS`` at startup for hints; an
        empty array tells it no documentation is available.
        """
        if len(args) == 2 and args[1].upper() == b"COUNT":
            return len(self._commands)
        return []

    def _info(self, args: list[bytes]) -> RespValue:
        stats, p = self._stats, self._persistence
        sections: dict[str, dict[str, object]] = {
            "Server": {
                "mini_redis_version": __version__,
                "python_version": platform.python_version(),
                "tcp_port": self.port,
                "uptime_in_seconds": stats.uptime_seconds,
            },
            "Clients": {
                "connected_clients": stats.connected_clients,
                "rejected_connections": stats.rejected_connections,
                "timed_out_clients": stats.timed_out_clients,
            },
            "Stats": {
                "total_connections_received": stats.total_connections_received,
                "total_commands_processed": stats.total_commands_processed,
                "protocol_errors": stats.protocol_errors,
                "expired_keys": self._storage.expired_keys_total,
            },
            "Persistence": {
                "persistence_enabled": int(p is not None),
                "changes_since_last_save": self._storage.dirty,
                "last_save_time_ms": (p.last_save_at_ms if p else None) or 0,
                "last_save_status": "ok" if p is None or p.last_save_ok else "err",
                "aof_enabled": int(p is not None and p.aof is not None),
                "aof_write_errors": p.aof.write_errors if p and p.aof else 0,
            },
            "Keyspace": {"keys": self._storage.dbsize()},
        }
        wanted = args[1].decode("utf-8", "replace").lower() if len(args) > 1 else None
        lines: list[str] = []
        for title, values in sections.items():
            if wanted not in (None, "all", "everything", title.lower()):
                continue
            lines.append(f"# {title}")
            lines.extend(f"{k}:{v}" for k, v in values.items())
            lines.append("")
        return "\r\n".join(lines).encode()
