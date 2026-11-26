"""RESP2 (Redis Serialization Protocol) parsing and encoding.

The parser is *sans-IO*: it never touches a socket. The server feeds it
whatever bytes ``StreamReader.read()`` returned, and asks for complete frames.
This makes the parser trivially unit-testable with partial input and lets the
same code parse client requests, server replies (benchmark/tests) and the
append-only log.

Wire format summary::

    +OK\\r\\n                 simple string
    -ERR message\\r\\n        error
    :42\\r\\n                 integer
    $5\\r\\nhello\\r\\n        bulk string (binary safe, length-prefixed)
    $-1\\r\\n                 null bulk string
    *2\\r\\n$1\\r\\na\\r\\n:1\\r\\n  array (elements may be nested arrays)
    *-1\\r\\n                 null array

Safety limits (all enforced *before* allocating memory for the payload):

* ``max_bulk_length``: largest bulk string accepted.
* ``max_array_length``: largest declared array length.
* ``max_depth``: deepest array nesting.
* ``max_buffer``: largest amount of unparsed data buffered for one client.
* ``max_line_length``: longest header / simple / inline line.
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Final, TypeAlias

from mini_redis.exceptions import ProtocolError

CRLF: Final = b"\r\n"
_INT_RE = re.compile(rb"-?[0-9]{1,19}")
_TYPE_MARKERS = frozenset(b"+-:$*")


@dataclass(frozen=True, slots=True)
class SimpleString:
    """A RESP simple string such as ``+OK``."""

    value: str


@dataclass(frozen=True, slots=True)
class ErrorReply:
    """A RESP error such as ``-ERR unknown command``."""

    message: str


RespValue: TypeAlias = SimpleString | ErrorReply | int | bytes | list["RespValue"] | None

OK: Final = SimpleString("OK")
PONG: Final = SimpleString("PONG")


class _IncompleteError(Exception):
    """Internal signal: more bytes are needed to finish the current frame."""

    def __init__(self, needed_total: int = 0) -> None:
        self.needed_total = needed_total


# --------------------------------------------------------------------------
# Encoding
# --------------------------------------------------------------------------
def _single_line(text: str) -> bytes:
    """Encode text for a simple string/error, neutralising CR/LF.

    Without this, an error message that echoes client input could inject
    extra RESP frames into the reply stream.
    """
    return text.replace("\r", " ").replace("\n", " ").encode("utf-8", "replace")


def encode(value: RespValue) -> bytes:
    """Serialise a Python value as RESP2."""
    out = bytearray()
    _encode_into(value, out)
    return bytes(out)


def _encode_into(value: RespValue, out: bytearray) -> None:
    if value is None:
        out += b"$-1\r\n"
    elif isinstance(value, bytes):
        out += b"$%d\r\n" % len(value)
        out += value
        out += CRLF
    elif isinstance(value, SimpleString):
        out += b"+" + _single_line(value.value) + CRLF
    elif isinstance(value, ErrorReply):
        out += b"-" + _single_line(value.message) + CRLF
    elif isinstance(value, bool):  # bool is an int subclass; refuse ambiguity
        raise TypeError("booleans cannot be encoded in RESP2")
    elif isinstance(value, int):
        out += b":%d\r\n" % value
    elif isinstance(value, list):
        out += b"*%d\r\n" % len(value)
        for item in value:
            _encode_into(item, out)
    else:
        raise TypeError(f"cannot encode {type(value).__name__} as RESP")


def encode_command(*parts: bytes | str | int) -> bytes:
    """Encode a client command as an array of bulk strings."""
    items: list[RespValue] = []
    for part in parts:
        if isinstance(part, bytes):
            items.append(part)
        elif isinstance(part, str):
            items.append(part.encode("utf-8"))
        else:
            items.append(str(part).encode())
    return encode(items)


# --------------------------------------------------------------------------
# Parsing
# --------------------------------------------------------------------------
class RespParser:
    """Incremental RESP2 parser.

    Usage::

        parser.feed(chunk)
        for frame in parser.frames():
            handle(frame)

    ``allow_inline`` enables Redis "inline commands" (``PING\\r\\n`` typed
    into telnet/netcat). Inline commands are split on whitespace; quoting is
    not supported.
    """

    def __init__(
        self,
        *,
        max_bulk_length: int = 16 * 1024 * 1024,
        max_array_length: int = 1024 * 1024,
        max_depth: int = 8,
        max_buffer: int | None = None,
        max_line_length: int = 64 * 1024,
        allow_inline: bool = False,
    ) -> None:
        self._buf = bytearray()
        self._pos = 0
        self._needed = 0  # buffer length required before re-trying a parse
        self.max_bulk_length = max_bulk_length
        self.max_array_length = max_array_length
        self.max_depth = max_depth
        self.max_buffer = max_buffer if max_buffer is not None else max_bulk_length + 1024 * 1024
        self.max_line_length = max_line_length
        self.allow_inline = allow_inline

    @property
    def buffered(self) -> int:
        """Number of received bytes not yet consumed by a complete frame."""
        return len(self._buf) - self._pos

    def feed(self, data: bytes) -> None:
        self._buf += data

    def frames(self) -> Iterator[RespValue]:
        """Yield every complete frame currently buffered.

        Stops when the remaining bytes form an incomplete frame. Raises
        :class:`ProtocolError` (after yielding any earlier valid frames) if the
        input is invalid or exceeds a configured limit.
        """
        while self._pos < len(self._buf):
            if len(self._buf) < self._needed:
                break  # known to be incomplete; avoid re-parsing large frames
            try:
                value, end = self._parse(self._pos, depth=1, top_level=True)
            except _IncompleteError as inc:
                self._needed = inc.needed_total
                break
            self._pos = end
            self._needed = 0
            self._compact()
            yield value
        self._check_buffer_limit()

    def _check_buffer_limit(self) -> None:
        if self.buffered > self.max_buffer:
            raise ProtocolError("request exceeds maximum size")

    def _compact(self) -> None:
        if self._pos == len(self._buf):
            self._buf.clear()
            self._pos = 0
        elif self._pos > 64 * 1024:
            del self._buf[: self._pos]
            self._pos = 0

    # -- low level -----------------------------------------------------------
    def _read_line(self, pos: int) -> tuple[bytes, int]:
        end = self._buf.find(CRLF, pos)
        if end == -1:
            if len(self._buf) - pos > self.max_line_length:
                raise ProtocolError("line too long")
            raise _IncompleteError
        if end - pos > self.max_line_length:
            raise ProtocolError("line too long")
        return bytes(self._buf[pos:end]), end + 2

    @staticmethod
    def _to_int(raw: bytes, what: str) -> int:
        if not _INT_RE.fullmatch(raw):
            raise ProtocolError(f"invalid {what}")
        return int(raw)

    def _parse(self, pos: int, depth: int, top_level: bool = False) -> tuple[RespValue, int]:
        if pos >= len(self._buf):
            raise _IncompleteError
        marker = self._buf[pos]
        if marker not in _TYPE_MARKERS:
            if top_level and self.allow_inline:
                return self._parse_inline(pos)
            raise ProtocolError(f"unexpected type byte {chr(marker)!r}")
        line, after = self._read_line(pos + 1)
        if marker == 0x2B:  # '+'
            return SimpleString(line.decode("utf-8", "replace")), after
        if marker == 0x2D:  # '-'
            return ErrorReply(line.decode("utf-8", "replace")), after
        if marker == 0x3A:  # ':'
            return self._to_int(line, "integer"), after
        if marker == 0x24:  # '$'
            return self._parse_bulk(line, after)
        return self._parse_array(line, after, depth)

    def _parse_bulk(self, header: bytes, pos: int) -> tuple[bytes | None, int]:
        length = self._to_int(header, "bulk length")
        if length == -1:
            return None, pos
        if length < 0 or length > self.max_bulk_length:
            raise ProtocolError("invalid bulk length")
        end = pos + length
        if len(self._buf) < end + 2:
            raise _IncompleteError(end + 2)
        if self._buf[end : end + 2] != CRLF:
            raise ProtocolError("bulk string not terminated by CRLF")
        return bytes(self._buf[pos:end]), end + 2

    def _parse_array(
        self, header: bytes, pos: int, depth: int
    ) -> tuple[list[RespValue] | None, int]:
        count = self._to_int(header, "multibulk length")
        if count == -1:
            return None, pos
        if count < 0 or count > self.max_array_length:
            raise ProtocolError("invalid multibulk length")
        if depth > self.max_depth:
            raise ProtocolError("maximum nesting depth exceeded")
        items: list[RespValue] = []
        for _ in range(count):
            item, pos = self._parse(pos, depth + 1)
            items.append(item)
        return items, pos

    def _parse_inline(self, pos: int) -> tuple[list[RespValue], int]:
        end = self._buf.find(b"\n", pos)
        if end == -1:
            if len(self._buf) - pos > self.max_line_length:
                raise ProtocolError("inline request too long")
            raise _IncompleteError
        if end - pos > self.max_line_length:
            raise ProtocolError("inline request too long")
        line = bytes(self._buf[pos:end]).rstrip(b"\r")
        return list(line.split()), end + 1


def as_command(frame: RespValue) -> list[bytes]:
    """Validate that a parsed frame is a client command (array of bulk strings)."""
    if not isinstance(frame, list):
        raise ProtocolError("expected an array of bulk strings")
    for item in frame:
        if not isinstance(item, bytes):
            raise ProtocolError("expected an array of bulk strings")
    return frame  # type: ignore[return-value]
