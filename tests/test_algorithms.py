from asyncio import gather, run, sleep, wait_for
from datetime import timedelta
from os import getenv
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from papilio_redis import Client
from papilio_redis.algo import (
    Decision,
    FixedQuota,
    Idempotency,
    IdempotencyConflict,
    IdempotencyLease,
    MultiDecision,
    MultiLimit,
    Pacer,
    Pending,
    Permit,
    Replay,
    Reservation,
    Semaphore,
    SlidingLog,
    claim,
)

_MINUTE = timedelta(minutes=1)


@pytest.fixture
def live_url() -> str:
    url = getenv("PAPILIO_TEST_REDIS_URL")
    if not url:
        pytest.skip("Set PAPILIO_TEST_REDIS_URL to run against Redis or Valkey.")
    return url


def test_configuration_rejects_empty_or_impossible_policies() -> None:
    async def exercise() -> None:
        async with Client.from_url("redis://localhost") as db:
            with pytest.raises(ValueError, match="positive permit limit"):
                Semaphore(db, prefix="jobs", limit=0, ttl=_MINUTE)
            with pytest.raises(ValueError, match="positive limit"):
                SlidingLog(db, prefix="exact", limit=0, period=_MINUTE)
            with pytest.raises(ValueError, match="quotas are required"):
                MultiLimit(db, prefix="quota", quotas=[])
            with pytest.raises(ValueError, match="positive whole number"):
                await claim(db, "job:1", ttl=timedelta())
            quota = MultiLimit(db, prefix="quota", quotas=[FixedQuota(2, _MINUTE)])
            with pytest.raises(ValueError, match="fit every quota"):
                await quota.take("user", cost=3)

    run(exercise())


def test_dedup_dispatches_one_native_command(monkeypatch: pytest.MonkeyPatch) -> None:
    native_set = AsyncMock(side_effect=[True, None])
    monkeypatch.setattr(Client, "set", native_set)

    async def exercise() -> None:
        async with Client.from_url("redis://localhost") as db:
            assert await claim(db, "job:1", ttl=_MINUTE)
            assert not await claim(db, "job:1", ttl=_MINUTE)

    run(exercise())
    assert native_set.await_count == 2
    native_set.assert_awaited_with("job:1", b"1", nx=True, px=60_000)


async def _wait_for_expiry(db: Client[bytes], key: str) -> None:
    async def until_expired() -> None:
        while await db.exists(key):
            await sleep(0.01)

    await wait_for(until_expired(), timeout=3)


def test_semaphore_concurrency_expiry_and_stale_release(live_url: str) -> None:
    async def exercise() -> None:
        prefix = f"papilio-test:{uuid4().hex}"
        key = f"{prefix}:semaphore:job"
        async with Client.from_url(live_url, protocol=2) as first:
            async with Client.from_url(
                live_url, protocol=3, decode_responses=True
            ) as second:
                primary = Semaphore(first, prefix=prefix, limit=3, ttl=_MINUTE)
                other = Semaphore(second, prefix=prefix, limit=3, ttl=_MINUTE)
                short = Semaphore(
                    first, prefix=prefix, limit=1, ttl=timedelta(milliseconds=40)
                )
                try:
                    attempts = (primary, other) * 12
                    results = await gather(
                        *(gate.try_acquire("job") for gate in attempts)
                    )
                    permits = [permit for permit in results if permit is not None]
                    assert len({permit.id for permit in permits}) == len(permits) == 3
                    assert await first.zcard(key) == 3
                    released = permits[0]
                    assert not await primary.release(Permit("other", released.id))
                    assert await other.release(released)
                    assert not await primary.release(released)
                    assert await primary.try_acquire("job") is not None
                    assert await other.try_acquire("job") is None

                    await first.delete(key)
                    expired = await short.try_acquire("job")
                    assert expired is not None
                    await _wait_for_expiry(first, key)
                    current = await primary.try_acquire("job")
                    assert current is not None and current.id != expired.id
                    assert not await primary.release(expired)
                    assert await first.zcard(key) == 1
                    assert await primary.release(current)
                    assert await first.exists(key) == 0
                finally:
                    await first.delete(key)

    run(exercise())


def test_dedup_claim_is_atomic_and_does_not_extend_ttl(live_url: str) -> None:
    async def exercise() -> None:
        key = f"papilio-test:{uuid4().hex}:dedup"
        async with Client.from_url(live_url) as db:
            try:
                decisions = await gather(
                    *(claim(db, key, ttl=_MINUTE) for _ in range(24))
                )
                assert sum(decisions) == 1
                ttl = await db.pttl(key)
                assert not await claim(db, key, ttl=_MINUTE * 2)
                assert 0 < await db.pttl(key) <= ttl
                await db.delete(key)
                assert await claim(db, key, ttl=timedelta(milliseconds=40))
                await _wait_for_expiry(db, key)
                assert await claim(db, key, ttl=_MINUTE)
            finally:
                await db.delete(key)

    run(exercise())


def test_multi_limit_never_partially_charges(live_url: str) -> None:
    async def exercise() -> None:
        prefix = f"papilio-test:{uuid4().hex}"
        keys = [
            f"{prefix}:multi:{subject}" for subject in ("alice", "bob", "race", "reset")
        ]
        async with Client.from_url(live_url, protocol=2) as first:
            async with Client.from_url(
                live_url, protocol=3, decode_responses=True
            ) as second:
                short_first = [FixedQuota(3, _MINUTE), FixedQuota(5, _MINUTE * 5)]
                long_first = [FixedQuota(3, _MINUTE), FixedQuota(3, _MINUTE * 5)]
                policy = MultiLimit(first, prefix=prefix, quotas=short_first)
                worker = MultiLimit(second, prefix=prefix, quotas=short_first)
                both = MultiLimit(first, prefix=prefix, quotas=long_first)
                try:
                    assert await policy.take("alice", cost=3) == MultiDecision(
                        True, (0, 2), 0
                    )
                    before = await first.get(keys[0])
                    ttl = await first.pttl(keys[0])
                    denied = await worker.take("alice", cost=2)
                    assert not denied.allowed and denied.remaining == (0, 2)
                    assert 0 < denied.retry_after_ms <= 60_000
                    assert await first.get(keys[0]) == before
                    assert 0 < await first.pttl(keys[0]) <= ttl

                    assert (await both.take("bob", cost=3)).allowed
                    denied = await both.take("bob")
                    assert not denied.allowed and denied.remaining == (0, 0)
                    assert 60_000 < denied.retry_after_ms <= 300_000

                    calls = (policy, worker) * 12
                    decisions = await gather(
                        *(limiter.take("race") for limiter in calls)
                    )
                    assert sum(result.allowed for result in decisions) == 3
                    assert (await policy.take("race")).remaining == (0, 2)

                    resets = MultiLimit(
                        first,
                        prefix=prefix,
                        quotas=[
                            FixedQuota(1, timedelta(milliseconds=60)),
                            FixedQuota(2, _MINUTE),
                        ],
                    )
                    assert await resets.take("reset") == MultiDecision(True, (0, 1), 0)
                    await sleep(0.08)
                    assert await resets.take("reset") == MultiDecision(True, (0, 0), 0)
                    denied = await resets.take("reset")
                    assert not denied.allowed and denied.remaining[1] == 0
                    assert denied.retry_after_ms > 10_000
                finally:
                    await first.delete(*keys)

    run(exercise())


def test_sliding_log_keeps_only_the_exact_window(live_url: str) -> None:
    async def exercise() -> None:
        prefix = f"papilio-test:{uuid4().hex}"
        key = f"{prefix}:log:job"
        async with Client.from_url(live_url) as db:
            log = SlidingLog(db, prefix=prefix, limit=3, period=_MINUTE)
            try:
                sec, micros = await db.time()
                now = sec * 1000 + micros // 1000
                assert (await log.take("job")).allowed
                assert (await log.take("job")).allowed
                expired, active = await db.zrange(key, 0, -1)
                await db.zadd(key, {expired: now - 60_001, active: now - 10})
                assert await log.take("job") == Decision(True, 3, 1, 0)
                decisions = await gather(*(log.take("job") for _ in range(24)))
                assert sum(result.allowed for result in decisions) == 1
                assert await db.zcard(key) == 3
                assert expired not in await db.zrange(key, 0, -1)
                denied = await log.take("job")
                assert not denied.allowed and denied.remaining == 0
                assert 0 < denied.retry_after_ms < 60_000
                assert 0 < await db.pttl(key) <= 60_000
            finally:
                await db.delete(key)

    run(exercise())


def test_weighted_log_waits_until_enough_cost_expires(live_url: str) -> None:
    async def exercise() -> None:
        prefix = f"papilio-test:{uuid4().hex}"
        key = f"{prefix}:log:job"
        async with Client.from_url(live_url, protocol=3, decode_responses=True) as db:
            log = SlidingLog(db, prefix=prefix, limit=10, period=_MINUTE)
            try:
                assert await log.take("job", cost=2) == Decision(True, 10, 8, 0)
                assert await log.take("job", cost=5) == Decision(True, 10, 3, 0)
                oldest, newest = await db.zrange(key, 0, -1)
                sec, micros = await db.time()
                now = sec * 1000 + micros // 1000
                await db.zadd(key, {oldest: now - 30_000, newest: now - 10_000})

                first = await log.take("job", cost=4)
                assert not first.allowed and first.remaining == 3
                assert 29_000 <= first.retry_after_ms <= 30_000
                second = await log.take("job", cost=6)
                assert not second.allowed and second.remaining == 3
                assert 49_000 <= second.retry_after_ms <= 50_000
                assert await db.zcard(key) == 2

                await db.zadd(key, {oldest: now - 60_001})
                assert await log.take("job", cost=4) == Decision(True, 10, 1, 0)
                assert await db.zcard(key) == 2
                assert oldest not in await db.zrange(key, 0, -1)
            finally:
                await db.delete(key)

    run(exercise())


def test_weighted_log_wraps_cumulative_counter_without_losing_quota(
    live_url: str,
) -> None:
    async def exercise() -> None:
        prefix = f"papilio-test:{uuid4().hex}"
        key = f"{prefix}:log:wrap"
        async with Client.from_url(live_url) as db:
            log = SlidingLog(db, prefix=prefix, limit=10, period=_MINUTE)
            try:
                sec, micros = await db.time()
                now = sec * 1000 + micros // 1000
                member = f"{0:016d}:{now}:{(1 << 52) - 1}:3"
                await db.zadd(key, {member: now})
                await db.pexpire(key, 60_000)
                assert await log.take("wrap", cost=5) == Decision(True, 10, 2, 0)
                denied = await log.take("wrap", cost=4)
                assert not denied.allowed and denied.remaining == 2
                assert await db.zcard(key) == 2
            finally:
                await db.delete(key)

    run(exercise())


def test_idempotency_reports_owner_conflict_and_replays_binary_results(
    live_url: str,
) -> None:
    async def exercise() -> None:
        prefix = f"papilio-test:{uuid4().hex}"
        key = f"{prefix}:idem:job"
        async with Client.from_url(live_url, protocol=3) as db:
            policy = Idempotency(
                db,
                prefix=prefix,
                lease_ttl=_MINUTE,
                result_ttl=_MINUTE * 2,
                max_result_bytes=16,
            )
            try:
                outcomes = await gather(
                    *(policy.begin("job", fingerprint="request-1") for _ in range(24))
                )
                leases = [
                    item for item in outcomes if isinstance(item, IdempotencyLease)
                ]
                assert len(leases) == 1
                assert sum(isinstance(item, Pending) for item in outcomes) == 23
                lease = leases[0]
                pending = await policy.begin("job", fingerprint="request-1")
                assert isinstance(pending, Pending)
                assert 0 < pending.retry_after_ms <= 60_000
                with pytest.raises(IdempotencyConflict):
                    await policy.begin("job", fingerprint="different")
                assert not await policy.complete(
                    IdempotencyLease("job", "wrong-token"), b"wrong"
                )
                with pytest.raises(ValueError, match="configured size"):
                    await policy.complete(lease, b"x" * 17)
                value = b"\x00\xffresult"
                assert await policy.complete(lease, value)
                assert not await policy.complete(lease, b"overwrite")
                assert not await policy.abandon(lease)
                assert await policy.begin("job", fingerprint="request-1") == Replay(
                    value
                )
                with pytest.raises(IdempotencyConflict):
                    await policy.begin("job", fingerprint="different")
                assert 60_000 < await db.pttl(key) <= 120_000
            finally:
                await db.delete(key)

    run(exercise())


def test_idempotency_expiry_reclaim_and_owner_only_abandon(live_url: str) -> None:
    async def exercise() -> None:
        prefix = f"papilio-test:{uuid4().hex}"
        key = f"{prefix}:idem:job"
        short = timedelta(milliseconds=60)
        async with Client.from_url(live_url) as db:
            expires = Idempotency(db, prefix=prefix, lease_ttl=short, result_ttl=short)
            longer = Idempotency(db, prefix=prefix, lease_ttl=_MINUTE, result_ttl=short)
            try:
                expired = await expires.begin("job", fingerprint="first")
                assert isinstance(expired, IdempotencyLease)
                await _wait_for_expiry(db, key)
                owner = await longer.begin("job", fingerprint="second")
                assert isinstance(owner, IdempotencyLease)
                assert not await longer.complete(expired, b"stale")
                assert not await longer.abandon(expired)
                assert await longer.abandon(owner)
                assert not await longer.abandon(owner)
                owner = await longer.begin("job", fingerprint="third")
                assert isinstance(owner, IdempotencyLease)
                assert await longer.complete(owner, b"")
                # An empty payload is a completed result, not a pending lease.
                assert await longer.begin("job", fingerprint="third") == Replay(b"")
                await _wait_for_expiry(db, key)
                assert isinstance(
                    await longer.begin("job", fingerprint="third"), IdempotencyLease
                )
            finally:
                await db.delete(key)

    run(exercise())


def test_pacer_bounds_reservations_without_waiting_or_charging_denials(
    live_url: str,
) -> None:
    async def exercise() -> None:
        prefix = f"papilio-test:{uuid4().hex}"
        key = f"{prefix}:pace:job"
        async with Client.from_url(live_url) as db:
            pacer = Pacer(
                db,
                prefix=prefix,
                interval=timedelta(seconds=5),
                max_delay=timedelta(seconds=10),
            )
            try:
                results = await gather(*(pacer.reserve("job") for _ in range(16)))
                accepted = sorted(
                    result.delay_ms for result in results if result.allowed
                )
                assert len(accepted) == 3
                assert accepted[0] == 0
                assert 4_000 <= accepted[1] <= 5_000
                assert 9_000 <= accepted[2] <= 10_000
                before = await db.get(key)
                denied = await pacer.reserve("job")
                assert denied == Reservation(False, 0, denied.retry_after_ms)
                assert 0 < denied.retry_after_ms <= 5_000
                assert await db.get(key) == before
                assert await pacer.reserve("other") == Reservation(True, 0, 0)
            finally:
                await db.delete(key, f"{prefix}:pace:other")

    run(exercise())


def test_weighted_log_searches_multiple_expiry_positions(live_url: str) -> None:
    async def exercise() -> None:
        prefix = f"papilio-test:{uuid4().hex}"
        key = f"{prefix}:log:search"
        async with Client.from_url(live_url) as db:
            log = SlidingLog(db, prefix=prefix, limit=30, period=_MINUTE)
            try:
                for cost in (1, 2, 4, 8):
                    assert (await log.take("search", cost=cost)).allowed
                members = await db.zrange(key, 0, -1)
                seconds, micros = await db.time()
                now = seconds * 1000 + micros // 1000
                scores = (now - 35_000, now - 25_000, now - 15_000, now - 5_000)
                await db.zadd(key, dict(zip(members, scores, strict=True)))
                denied = await log.take("search", cost=22)
                assert not denied.allowed and denied.remaining == 15
                assert 44_000 <= denied.retry_after_ms <= 45_000
                assert await db.zcard(key) == 4
            finally:
                await db.delete(key)

    run(exercise())
