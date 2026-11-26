"""Exception hierarchy for Mini Redis.

Each exception type maps to one failure domain so callers can decide how to
react: protocol errors close the connection, command errors become RESP error
replies, and persistence errors are logged without leaking details to clients.
"""

from __future__ import annotations


class MiniRedisError(Exception):
    """Base class for all Mini Redis errors."""


class ProtocolError(MiniRedisError):
    """The client sent bytes that are not valid RESP (or exceed a limit).

    The connection's byte stream can no longer be trusted after this, so the
    server replies with an error and closes the connection, as Redis does.
    """


class CommandError(MiniRedisError):
    """A well-formed command failed; the message becomes a RESP error reply.

    The message must start with an error code such as ``ERR`` (Redis
    convention), for example ``ERR value is not an integer or out of range``.
    """


class PersistenceError(MiniRedisError):
    """Saving or loading data on disk failed."""


class SnapshotCorruptedError(PersistenceError):
    """A snapshot file exists but cannot be parsed or fails validation."""
