"""Command semantics and argument validation, without a network."""

from __future__ import annotations

import pytest

from mini_redis.commands import CommandProcessor, printable
from mini_redis.protocol import OK, PONG, ErrorReply, RespValue, SimpleString
from mini_redis.stats import ServerStats
from mini_redis.storage import Storage
from tests.conftest import FakeClock


@pytest.fixture
def storage(clock: FakeClock) -> Storage:
    return Storage(clock=clock)


@pytest.fixture
def run(storage: Storage):  # type: ignore[no-untyped-def]
    processor = CommandProcessor(storage, stats=ServerStats())

    async def _run(*parts: str | bytes) -> RespValue:
        args = [p.encode() if isinstance(p, str) else p for p in parts]
        return await processor.execute(args)

    return _run


def is_error(reply: RespValue, fragment: str = "") -> bool:
    return isinstance(reply, ErrorReply) and fragment in reply.message


async def test_ping_and_echo(run) -> None:  # type: ignore[no-untyped-def]
    assert await run("PING") == PONG
    assert await run("ping", "hello") == b"hello"
    assert is_error(await run("PING", "a", "b"), "wrong number of arguments")
    assert await run("ECHO", "héllo") == "héllo".encode()
    assert is_error(await run("ECHO"), "wrong number of arguments for 'echo'")


async def test_commands_are_case_insensitive(run) -> None:  # type: ignore[no-untyped-def]
    assert await run("sEt", "k", "v") == OK
    assert await run("get", "k") == b"v"


async def test_set_get_basic(run) -> None:  # type: ignore[no-untyped-def]
    assert await run("GET", "missing") is None
    assert await run("SET", "k", "v") == OK
    assert await run("GET", "k") == b"v"


async def test_set_with_expiration(run, clock: FakeClock) -> None:  # type: ignore[no-untyped-def]
    assert await run("SET", "a", "1", "EX", "10") == OK
    assert await run("TTL", "a") == 10
    assert await run("SET", "b", "1", "px", "1500") == OK
    assert await run("PTTL", "b") == 1500
    clock.advance(1500)
    assert await run("GET", "b") is None


async def test_set_nx_xx(run) -> None:  # type: ignore[no-untyped-def]
    assert await run("SET", "k", "v", "XX") is None
    assert await run("SET", "k", "v", "NX") == OK
    assert await run("SET", "k", "w", "NX") is None
    assert await run("SET", "k", "w", "XX") == OK
    assert await run("GET", "k") == b"w"


async def test_set_keepttl(run) -> None:  # type: ignore[no-untyped-def]
    await run("SET", "k", "v", "EX", "100")
    await run("SET", "k", "v2", "KEEPTTL")
    assert await run("TTL", "k") == 100


@pytest.mark.parametrize(
    "args",
    [
        ("SET", "k", "v", "NX", "XX"),
        ("SET", "k", "v", "EX"),
        ("SET", "k", "v", "EX", "1", "PX", "1"),
        ("SET", "k", "v", "EX", "1", "KEEPTTL"),
        ("SET", "k", "v", "BOGUS"),
    ],
)
async def test_set_syntax_errors(run, args: tuple[str, ...]) -> None:  # type: ignore[no-untyped-def]
    assert is_error(await run(*args), "syntax error")


@pytest.mark.parametrize("amount", ["0", "-1", "abc", "1.5", "99999999999999999999"])
async def test_set_invalid_expire(run, amount: str) -> None:  # type: ignore[no-untyped-def]
    reply = await run("SET", "k", "v", "EX", amount)
    assert isinstance(reply, ErrorReply)
    assert reply.message.startswith("ERR")
    assert await run("EXISTS", "k") == 0


async def test_set_rejects_absurd_ttl(run) -> None:  # type: ignore[no-untyped-def]
    assert is_error(await run("SET", "k", "v", "EX", str(2**62)), "invalid expire time")


async def test_del_and_exists(run) -> None:  # type: ignore[no-untyped-def]
    await run("MSET", "a", "1", "b", "2")
    assert await run("EXISTS", "a", "b", "c", "a") == 3
    assert await run("DEL", "a", "c") == 1
    assert await run("EXISTS", "a") == 0
    assert is_error(await run("DEL"), "wrong number of arguments")


async def test_expire_ttl_persist(run, clock: FakeClock) -> None:  # type: ignore[no-untyped-def]
    assert await run("EXPIRE", "missing", "10") == 0
    assert await run("TTL", "missing") == -2
    await run("SET", "k", "v")
    assert await run("TTL", "k") == -1
    assert await run("EXPIRE", "k", "10") == 1
    clock.advance(2400)
    assert await run("TTL", "k") == 8  # 7.6 s rounds to 8, like Redis
    assert await run("PERSIST", "k") == 1
    assert await run("PERSIST", "k") == 0
    assert await run("TTL", "k") == -1


async def test_expire_non_positive_deletes(run) -> None:  # type: ignore[no-untyped-def]
    await run("SET", "k", "v")
    assert await run("EXPIRE", "k", "-10") == 1
    assert await run("GET", "k") is None


async def test_pexpire(run, clock: FakeClock) -> None:  # type: ignore[no-untyped-def]
    await run("SET", "k", "v")
    assert await run("PEXPIRE", "k", "250") == 1
    clock.advance(250)
    assert await run("EXISTS", "k") == 0


async def test_expire_invalid_values(run) -> None:  # type: ignore[no-untyped-def]
    await run("SET", "k", "v")
    assert is_error(await run("EXPIRE", "k", "soon"), "not an integer")
    assert is_error(await run("EXPIRE", "k", str(2**62)), "invalid expire time in 'expire'")
    assert is_error(await run("EXPIRE", "k"), "wrong number of arguments")


async def test_incr_decr(run) -> None:  # type: ignore[no-untyped-def]
    assert await run("INCR", "n") == 1
    assert await run("INCR", "n") == 2
    assert await run("DECR", "n") == 1
    assert await run("DECR", "m") == -1
    assert await run("INCRBY", "n", "-11") == -10
    assert await run("DECRBY", "n", "5") == -15
    assert await run("GET", "n") == b"-15"


async def test_incr_errors(run) -> None:  # type: ignore[no-untyped-def]
    await run("SET", "s", "hello")
    assert is_error(await run("INCR", "s"), "not an integer")
    assert is_error(await run("INCRBY", "n", "x"), "not an integer")
    await run("SET", "max", str(2**63 - 1))
    assert is_error(await run("INCR", "max"), "overflow")
    assert is_error(await run("DECRBY", "n", str(-(2**63))), "overflow")


async def test_mset_mget(run) -> None:  # type: ignore[no-untyped-def]
    assert await run("MSET", "a", "1", "b", "2") == OK
    assert await run("MGET", "a", "missing", "b") == [b"1", None, b"2"]
    assert is_error(await run("MSET", "a", "1", "b"), "wrong number of arguments for 'mset'")
    assert is_error(await run("MSET", "a"), "wrong number of arguments")


async def test_type_dbsize_flushdb(run) -> None:  # type: ignore[no-untyped-def]
    await run("MSET", "a", "1", "b", "2")
    assert await run("TYPE", "a") == SimpleString("string")
    assert await run("TYPE", "zzz") == SimpleString("none")
    assert await run("DBSIZE") == 2
    assert await run("FLUSHDB") == OK
    assert await run("DBSIZE") == 0
    assert await run("FLUSHDB", "ASYNC") == OK
    assert is_error(await run("FLUSHDB", "NOW"), "syntax error")


async def test_unknown_command_is_sanitised(run) -> None:  # type: ignore[no-untyped-def]
    reply = await run(b"BAD\r\nCMD\x00" + b"x" * 500)
    assert isinstance(reply, ErrorReply)
    assert reply.message.startswith("ERR unknown command 'BAD??CMD?")
    assert len(reply.message) < 120
    assert printable("é".encode()) == "é"


async def test_save_without_persistence(run) -> None:  # type: ignore[no-untyped-def]
    assert is_error(await run("SAVE"), "persistence is disabled")


async def test_info(run) -> None:  # type: ignore[no-untyped-def]
    await run("SET", "a", "1")
    info = await run("INFO")
    assert isinstance(info, bytes)
    text = info.decode()
    assert "# Server" in text
    assert "keys:1" in text
    assert "total_commands_processed:2" in text
    only = await run("INFO", "keyspace")
    assert isinstance(only, bytes)
    assert b"# Server" not in only
    assert b"keys:1" in only


async def test_command_stub(run) -> None:  # type: ignore[no-untyped-def]
    assert await run("COMMAND", "DOCS") == []
    count = await run("COMMAND", "COUNT")
    assert isinstance(count, int)
    assert count > 15


async def test_binary_keys_and_values(run) -> None:  # type: ignore[no-untyped-def]
    key, value = b"\x00\xffkey", b"\r\n\x00binary"
    assert await run("SET", key, value) == OK
    assert await run("GET", key) == value


def test_command_names_cover_required_set() -> None:
    names = set(CommandProcessor(Storage()).command_names)
    required = {
        "PING", "ECHO", "SET", "GET", "DEL", "EXISTS", "EXPIRE", "TTL", "PERSIST",
        "INCR", "DECR", "MSET", "MGET", "TYPE", "DBSIZE", "FLUSHDB", "SAVE",
    }  # fmt: skip
    assert required <= names
