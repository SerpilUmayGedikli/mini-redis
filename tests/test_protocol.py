"""RESP encoding/decoding, partial input and safety limits."""

from __future__ import annotations

import pytest

from mini_redis.exceptions import ProtocolError
from mini_redis.protocol import (
    OK,
    ErrorReply,
    RespParser,
    RespValue,
    SimpleString,
    as_command,
    encode,
    encode_command,
)


def parse_all(data: bytes, **limits: int) -> list[RespValue]:
    parser = RespParser(**limits)  # type: ignore[arg-type]
    parser.feed(data)
    return list(parser.frames())


# ----------------------------------------------------------------- encoding
@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (OK, b"+OK\r\n"),
        (ErrorReply("ERR bad"), b"-ERR bad\r\n"),
        (42, b":42\r\n"),
        (-7, b":-7\r\n"),
        (b"hello", b"$5\r\nhello\r\n"),
        (b"", b"$0\r\n\r\n"),
        (None, b"$-1\r\n"),
        ([], b"*0\r\n"),
        ([b"a", 1, None], b"*3\r\n$1\r\na\r\n:1\r\n$-1\r\n"),
        ([[b"x"], [1, [2]]], b"*2\r\n*1\r\n$1\r\nx\r\n*2\r\n:1\r\n*1\r\n:2\r\n"),
    ],
)
def test_encode(value: RespValue, expected: bytes) -> None:
    assert encode(value) == expected


def test_encode_neutralises_crlf_in_simple_strings_and_errors() -> None:
    # Otherwise echoed client input could inject a forged reply frame.
    assert encode(ErrorReply("ERR x\r\n+OK")) == b"-ERR x  +OK\r\n"
    assert encode(SimpleString("a\nb")) == b"+a b\r\n"


def test_encode_rejects_unsupported_types() -> None:
    with pytest.raises(TypeError):
        encode(True)
    with pytest.raises(TypeError):
        encode(3.5)  # type: ignore[arg-type]


def test_encode_command_accepts_str_bytes_and_int() -> None:
    assert encode_command("SET", b"k", 10) == b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$2\r\n10\r\n"


def test_encode_utf8() -> None:
    assert encode("héllo".encode()) == b"$6\r\nh\xc3\xa9llo\r\n"


# ----------------------------------------------------------------- parsing
def test_parse_every_type() -> None:
    data = b"+OK\r\n-ERR no\r\n:-12\r\n$3\r\nfoo\r\n$-1\r\n*-1\r\n*0\r\n"
    assert parse_all(data) == [OK, ErrorReply("ERR no"), -12, b"foo", None, None, []]


def test_parse_nested_arrays() -> None:
    assert parse_all(b"*2\r\n*2\r\n:1\r\n:2\r\n*1\r\n$1\r\na\r\n") == [[[1, 2], [b"a"]]]


def test_bulk_strings_are_binary_safe() -> None:
    payload = b"a\r\nb\x00\xff"
    assert parse_all(encode(payload)) == [payload]


def test_roundtrip_complex_value() -> None:
    value: RespValue = [b"x" * 1000, [1, -2, None, [b""]], OK, ErrorReply("E")]
    assert parse_all(encode(value)) == [value]


def test_partial_input_byte_by_byte() -> None:
    message = encode_command("SET", "key", "value with spaces")
    parser = RespParser()
    frames: list[RespValue] = []
    for i in range(len(message)):
        parser.feed(message[i : i + 1])
        frames.extend(parser.frames())
        if i < len(message) - 1:
            assert frames == []
    assert frames == [[b"SET", b"key", b"value with spaces"]]
    assert parser.buffered == 0


def test_pipelined_frames_in_one_chunk_and_split_across_chunks() -> None:
    stream = encode_command("PING") * 3 + encode_command("ECHO", "hi")
    parser = RespParser()
    parser.feed(stream[:20])
    first = list(parser.frames())
    parser.feed(stream[20:])
    rest = list(parser.frames())
    assert first + rest == [[b"PING"]] * 3 + [[b"ECHO", b"hi"]]


def test_large_bulk_string_received_in_chunks() -> None:
    value = bytes(range(256)) * 4096  # 1 MiB of binary data
    message = encode_command("SET", "big", value)
    parser = RespParser()
    frames: list[RespValue] = []
    for start in range(0, len(message), 65536):
        parser.feed(message[start : start + 65536])
        frames.extend(parser.frames())
    assert frames == [[b"SET", b"big", value]]


def test_buffer_is_compacted_after_many_frames() -> None:
    parser = RespParser()
    parser.feed(encode_command("PING") * 10_000 + b"*1\r\n")
    assert len(list(parser.frames())) == 10_000
    assert parser.buffered == 4


@pytest.mark.parametrize(
    "data",
    [
        b"?what\r\n",  # unknown type byte
        b":12a\r\n",  # bad integer
        b":+5\r\n",  # Python int() would accept this; RESP must not
        b": 5\r\n",
        b"$abc\r\n",
        b"$-2\r\n",  # only -1 is a valid negative length
        b"*-5\r\n",
        b"$3\r\nfooXX",  # bulk not terminated by CRLF
        b"$99999999999999999999\r\n",  # overflowing length
    ],
)
def test_invalid_messages_raise_protocol_error(data: bytes) -> None:
    with pytest.raises(ProtocolError):
        parse_all(data)


def test_valid_frames_before_an_error_are_still_yielded() -> None:
    parser = RespParser()
    parser.feed(b"+OK\r\n?bad\r\n")
    frames = parser.frames()
    assert next(frames) == OK
    with pytest.raises(ProtocolError):
        next(frames)


def test_bulk_length_limit_is_checked_before_reading_payload() -> None:
    # Only the header is sent; the limit must trigger without the payload.
    with pytest.raises(ProtocolError, match="bulk length"):
        parse_all(b"$1025\r\n", max_bulk_length=1024)


def test_array_length_limit() -> None:
    with pytest.raises(ProtocolError, match="multibulk length"):
        parse_all(b"*11\r\n", max_array_length=10)


def test_nesting_depth_limit() -> None:
    assert parse_all(b"*1\r\n*1\r\n:1\r\n", max_depth=2) == [[[1]]]
    with pytest.raises(ProtocolError, match="nesting"):
        parse_all(b"*1\r\n*1\r\n*1\r\n:1\r\n", max_depth=2)


def test_deeply_nested_attack_is_rejected_without_recursion_error() -> None:
    with pytest.raises(ProtocolError):
        parse_all(b"*1\r\n" * 100_000)


def test_line_without_crlf_is_limited() -> None:
    with pytest.raises(ProtocolError, match="line too long"):
        parse_all(b"+" + b"a" * 2000, max_line_length=1000)
    with pytest.raises(ProtocolError, match="line too long"):
        parse_all(b"+" + b"a" * 2000 + b"\r\n", max_line_length=1000)


def test_unparsed_buffer_limit() -> None:
    parser = RespParser(max_bulk_length=10_000, max_buffer=5_000)
    parser.feed(b"$9000\r\n" + b"x" * 6000)
    with pytest.raises(ProtocolError, match="maximum size"):
        list(parser.frames())


def test_incomplete_message_waits_for_more_data() -> None:
    parser = RespParser()
    for chunk in (b"*2\r\n$3\r\nGE", b"T\r\n$3", b"\r\nkey\r"):
        parser.feed(chunk)
        assert list(parser.frames()) == []
    parser.feed(b"\n")
    assert list(parser.frames()) == [[b"GET", b"key"]]


def test_inline_commands() -> None:
    parser = RespParser(allow_inline=True)
    parser.feed(b"SET  foo bar\r\nPING\n\r\n")
    assert list(parser.frames()) == [[b"SET", b"foo", b"bar"], [b"PING"], []]


def test_inline_commands_disabled_by_default() -> None:
    with pytest.raises(ProtocolError):
        parse_all(b"PING\r\n")


def test_inline_length_limit() -> None:
    parser = RespParser(allow_inline=True, max_line_length=100)
    parser.feed(b"A" * 200)
    with pytest.raises(ProtocolError, match="inline"):
        list(parser.frames())


def test_invalid_utf8_in_simple_string_is_replaced_not_crashing() -> None:
    assert parse_all(b"+\xff\xfe\r\n") == [SimpleString("��")]


def test_as_command_validation() -> None:
    assert as_command([b"GET", b"k"]) == [b"GET", b"k"]
    for frame in (b"GET", 5, None, [b"GET", 1], [[b"x"]]):
        with pytest.raises(ProtocolError):
            as_command(frame)  # type: ignore[arg-type]
