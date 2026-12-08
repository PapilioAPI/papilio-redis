from asyncio import run
from hashlib import sha1
from os import getenv
from typing import assert_type
from uuid import uuid4

import pytest
from redis.asyncio import Redis
from redis.exceptions import NoScriptError

from papilio_redis import Client


def test_url_and_borrowed_response_modes() -> None:
    with pytest.raises(ValueError, match="connection URL"):
        Client.from_url("redis://localhost?decode_responses=True")
    with pytest.raises(ValueError, match="legacy_responses"):
        Client.borrow(Redis())
    with pytest.raises(ValueError, match="decode_responses"):
        Client.borrow(Redis(legacy_responses=False, decode_responses=True))


@pytest.mark.parametrize("protocol", [2, 3])
def test_client_commands(protocol: int) -> None:
    url = getenv("PAPILIO_TEST_REDIS_URL")
    if not url:
        pytest.skip("Set PAPILIO_TEST_REDIS_URL to run against Redis or Valkey.")
    run(_exercise_client(url, protocol))


async def _exercise_client(url: str, protocol: int) -> None:
    prefix = f"papilio-test:{uuid4().hex}:"
    key, compound, stream = (prefix + part for part in ("value", "compound", "stream"))
    wire_protocol = 3 if protocol == 3 else 2
    db = Client.from_url(
        url, protocol=wire_protocol, max_connections=4, pool_timeout=0.1
    )
    text = Client.from_url(url, protocol=wire_protocol, decode_responses=True)
    async with db, text:
        try:
            assert assert_type(db, Client[bytes]) is db
            assert assert_type(text, Client[str]) is text
            assert await db.ping()
            seconds, micros = await db.time()
            assert seconds > 0 and 0 <= micros < 1_000_000
            assert await db.set(key, "one", nx=True, px=60_000)
            assert await db.set(key, "two", nx=True) is None
            assert assert_type(await db.get(key), bytes | None) == b"one"
            assert assert_type(await text.get(key), str | None) == "one"
            assert await db.mget([key, prefix + "missing"]) == [b"one", None]
            assert await db.type(key) == b"string"
            assert 0 < await db.pttl(key) <= 60_000
            assert await db.set(key, "two", get=True) == b"one"
            assert await db.pttl(key) == -1
            assert await db.execute("GET", key) == b"two"
            assert key.encode() in {
                item async for item in db.scan_iter(match=prefix + "*")
            }

            assert await db.hset(compound, {"stock": 0, "name": "item"}) == 2
            assert await text.hmget(compound, ["stock", "missing"]) == ["0", None]
            assert await db.hgetall(compound) == {b"stock": b"0", b"name": b"item"}
            assert await db.hincrby(compound, "stock") == 1
            assert await db.delete(compound) == 1
            assert await db.rpush(compound, "a", "a", "b") == 3
            assert await db.lpop(compound) == b"a"
            assert await db.lrange(compound, 0, -1) == [b"a", b"b"]
            await db.delete(compound)
            assert await db.sadd(compound, "a", "a", "b") == 2
            assert await db.sismember(compound, b"b")
            assert await db.smembers(compound) == {b"a", b"b"}
            await db.delete(compound)
            assert await db.zadd(compound, {"a": 2, "b": 1}) == 2
            assert await db.zrange(compound, 0, -1) == [b"b", b"a"]
            assert await db.zrange_with_scores(compound, 0, -1) == [
                (b"b", 1.0),
                (b"a", 2.0),
            ]
            assert await db.zscore(compound, "a") == 2
            await db.delete(compound)
            assert await db.geoadd(compound, 51.39, 35.68, "tehran") == 1
            await db.delete(compound)
            assert await db.setbit(compound, 7, 1) == 0
            assert await db.bitcount(compound) == 1
            assert await db.bitfield_get(compound, "u8", 0) == 1
            await db.delete(compound)
            assert await db.pfadd(compound, "a", "b", "a") == 1
            assert await db.pfcount(compound) == 2
            event = await db.xadd(stream, {"event": "created"})
            assert event is not None
            assert await db.xrange(stream) == [(event, {b"event": b"created"})]
            assert await db.xread({stream: "0-0"}) == {
                stream.encode(): [(event, {b"event": b"created"})]
            }
            assert await db.xgroup_create(stream, "workers", id="0-0")
            assert await db.xreadgroup("workers", "one", {stream: ">"}) == {
                stream.encode(): [(event, {b"event": b"created"})]
            }
            assert await db.xack(stream, "workers", event) == 1

            source = f"-- {prefix}\nreturn redis.call('GET', KEYS[1])"
            sha = sha1(source.encode(), usedforsecurity=False).hexdigest()
            with pytest.raises(NoScriptError):
                await db.evalsha(sha, keys=[key])
            assert await db.script(source)(keys=[key]) == b"two"
            assert await db.evalsha(sha, keys=[key], read_only=True) == b"two"
            assert await db.eval(source, keys=[key], read_only=True) == b"two"
            assert await db.native.script_load(source) == sha
            async with db.pipeline() as pipe:
                pipe.get(key)
                pipe.exists(stream)
                assert await pipe.execute() == [b"two", 1]
        finally:
            await db.delete(key, compound, stream)


def test_pool_is_not_transferred() -> None:
    url = getenv("PAPILIO_TEST_REDIS_URL")
    if not url:
        pytest.skip("Set PAPILIO_TEST_REDIS_URL to run against Redis or Valkey.")
    run(_exercise_pool(url))


async def _exercise_pool(url: str) -> None:
    async with Client.from_url(url) as owner:
        pool = owner.native.connection_pool
        client = Client.from_pool(pool)
        async with client:
            assert await client.ping()
        async with Redis(connection_pool=pool) as borrowed:
            async with Client.borrow(borrowed) as view:
                assert view.native is borrowed
                assert await view.ping()
