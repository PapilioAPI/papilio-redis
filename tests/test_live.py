from asyncio import run
from os import getenv
from typing import cast
from uuid import uuid4

import pytest

_COUNTER = """
local count = redis.call('INCR', KEYS[1])
if count == 1 then
    redis.call('PEXPIRE', KEYS[1], ARGV[1])
end
local now = redis.call('TIME')
return {count, tonumber(now[1])}
"""


def test_shared_server_primitives() -> None:
    url = getenv("PAPILIO_TEST_REDIS_URL")
    if not url:
        pytest.skip("Set PAPILIO_TEST_REDIS_URL to run against Redis or Valkey.")
    run(_check_server(url))


async def _check_server(url: str) -> None:
    from redis.asyncio import from_url

    cache_key = f"papilio-test:cache:{uuid4().hex}"
    counter_key = f"papilio-test:counter:{uuid4().hex}"
    async with from_url(url, decode_responses=False) as client:
        try:
            assert await client.set(cache_key, b"\x00\xff", nx=True, px=60_000)
            assert not await client.set(cache_key, b"other", nx=True)
            assert await client.get(cache_key) == b"\x00\xff"

            increment = client.register_script(_COUNTER)
            first = cast(list[int], await increment(keys=[counter_key], args=[60_000]))
            second = cast(list[int], await increment(keys=[counter_key], args=[60_000]))
            assert first[0] == 1 and second[0] == 2
            assert first[1] > 0 and second[1] > 0
            assert 0 < await client.pttl(counter_key) <= 60_000
        finally:
            await client.delete(cache_key, counter_key)
