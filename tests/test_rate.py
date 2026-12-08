from asyncio import gather, run, sleep, wait_for
from datetime import timedelta
from os import getenv
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from redis.exceptions import NoScriptError, ResponseError, TimeoutError

from papilio_redis import Client
from papilio_redis.algo import Decision, FixedWindow, SlidingCounter, TokenBucket

_MINUTE = timedelta(minutes=1)


def test_invalid_rate_inputs_fail_before_io() -> None:
    db = Client.from_url("redis://localhost")
    with pytest.raises(ValueError, match="positive rate"):
        TokenBucket(db, prefix="upload", rate=0, period=_MINUTE, burst=2)
    with pytest.raises(ValueError, match="positive limit"):
        FixedWindow(db, prefix="quota", limit=0, period=_MINUTE)
    with pytest.raises(ValueError, match="whole number of milliseconds"):
        SlidingCounter(db, prefix="quota", limit=1, period=timedelta(microseconds=200))
    with pytest.raises(ValueError, match="exact Redis Lua arithmetic"):
        TokenBucket(db, prefix="upload", rate=1, period=_MINUTE, burst=1 << 52)

    async def wrong_cost() -> None:
        async with db:
            bucket = TokenBucket(db, prefix="upload", rate=1, period=_MINUTE, burst=2)
            window = FixedWindow(db, prefix="quota", limit=1, period=_MINUTE)
            with pytest.raises(ValueError, match="burst capacity"):
                await bucket.take("user", cost=3)
            with pytest.raises(ValueError, match="window limit"):
                await window.take("user", cost=0)

    run(wrong_cost())


@pytest.mark.parametrize("cold", [True, False])
def test_script_dispatch_uses_one_command_or_one_cache_fallback(
    cold: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    cached = (
        AsyncMock(side_effect=NoScriptError())
        if cold
        else AsyncMock(return_value=[1, 0, 0])
    )
    load = AsyncMock(return_value=[1, 0, 0])
    monkeypatch.setattr(Client, "evalsha", cached)
    monkeypatch.setattr(Client, "eval", load)

    async def take() -> None:
        async with Client.from_url("redis://localhost") as db:
            bucket = TokenBucket(db, prefix="upload", rate=1, period=_MINUTE, burst=1)
            assert await bucket.take("user") == Decision(True, 1, 0, 0)

    run(take())
    cached.assert_awaited_once()
    if cold:
        load.assert_awaited_once()
    else:
        load.assert_not_awaited()


def test_ambiguous_network_error_never_replays_the_script(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cached = AsyncMock(side_effect=TimeoutError())
    load = AsyncMock()
    monkeypatch.setattr(Client, "evalsha", cached)
    monkeypatch.setattr(Client, "eval", load)

    async def take() -> None:
        async with Client.from_url("redis://localhost") as db:
            policy = FixedWindow(db, prefix="quota", limit=1, period=_MINUTE)
            with pytest.raises(TimeoutError):
                await policy.take("user")

    run(take())
    cached.assert_awaited_once()
    load.assert_not_awaited()


def test_policies_on_redis_or_valkey() -> None:
    url = getenv("PAPILIO_TEST_REDIS_URL")
    if not url:
        pytest.skip("Set PAPILIO_TEST_REDIS_URL to run against Redis or Valkey.")
    run(_exercise_policies(url))


async def _exercise_policies(url: str) -> None:
    prefix = f"papilio-test:{uuid4().hex}"
    keys = [f"{prefix}:{kind}:user" for kind in ("token", "fixed", "sliding")]
    async with Client.from_url(url, protocol=2) as first:
        async with Client.from_url(url, protocol=3, decode_responses=True) as second:
            try:
                seconds, micros = await first.time()
                to_boundary = 60000 - (seconds * 1000 + micros // 1000) % 60000
                if to_boundary < 500:
                    await sleep((to_boundary + 1) / 1000)

                token_buckets = (
                    TokenBucket(first, prefix=prefix, rate=1, period=_MINUTE, burst=5),
                    TokenBucket(second, prefix=prefix, rate=1, period=_MINUTE, burst=5),
                )
                fixed_windows = (
                    FixedWindow(first, prefix=prefix, limit=5, period=_MINUTE),
                    FixedWindow(second, prefix=prefix, limit=5, period=_MINUTE),
                )
                sliding_counters = (
                    SlidingCounter(first, prefix=prefix, limit=5, period=_MINUTE),
                    SlidingCounter(second, prefix=prefix, limit=5, period=_MINUTE),
                )
                for key, policies in zip(
                    keys, (token_buckets, fixed_windows, sliding_counters)
                ):
                    assert await policies[0].take("user", cost=3) == Decision(
                        True, 5, 2, 0
                    )
                    before = await first.get(key)
                    ttl = await first.pttl(key)
                    denied = await policies[1].take("user", cost=3)
                    assert not denied.allowed
                    assert denied.remaining == 2
                    assert 0 < denied.retry_after_ms <= ttl
                    assert await first.get(key) == before
                    assert 0 < await first.pttl(key) <= ttl
                    decisions = await gather(
                        *(policies[i % 2].take("user") for i in range(24))
                    )
                    assert sum(decision.allowed for decision in decisions) == 2

                await first.set(keys[0], "malformed")
                with pytest.raises(ResponseError, match="invalid token bucket state"):
                    await token_buckets[0].take("user")
                seconds, micros = await first.time()
                now = seconds * 1000 + micros // 1000
                await first.set(keys[0], f"300000:{now - 120000}")
                assert await token_buckets[0].take("user", cost=2) == Decision(
                    True, 5, 0, 0
                )

                window = now // 60000
                await first.set(keys[2], f"{window - 1}:5:0")
                denied = await sliding_counters[1].take("user", cost=5)
                assert not denied.allowed and 0 < denied.retry_after_ms <= 60000
                await first.set(keys[2], f"{window}:5:0")
                denied = await sliding_counters[1].take("user", cost=5)
                assert not denied.allowed and 60000 < denied.retry_after_ms <= 120000
                await first.set(keys[2], f"{window - 2}:5:5")
                assert await sliding_counters[0].take("user", cost=5) == Decision(
                    True, 5, 0, 0
                )

                await first.delete(keys[1])
                short = FixedWindow(
                    first, prefix=prefix, limit=1, period=timedelta(milliseconds=40)
                )
                assert (await short.take("user")).allowed

                async def wait_until_expired() -> None:
                    while await first.exists(keys[1]):
                        await sleep(0.015)

                await wait_for(wait_until_expired(), timeout=2)
                assert (await short.take("user")).allowed
            finally:
                await first.delete(*keys)
