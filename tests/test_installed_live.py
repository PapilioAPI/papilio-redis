from asyncio import run
from datetime import timedelta
from os import getenv
from uuid import uuid4

import pytest

from papilio_redis import Client, store
from papilio_redis.algo import TokenBucket


def test_installed_store_and_algorithm() -> None:
    url = getenv("PAPILIO_TEST_REDIS_URL")
    if not url:
        pytest.skip("Set PAPILIO_TEST_REDIS_URL to run the installed package live.")

    @store.model
    class Counter(store.Model):
        count: int

    async def verify() -> None:
        async with Client.from_url(url) as db:
            ns = f"papilio-smoke:{uuid4().hex}"
            counters = store.Hash(db, Counter, ns=ns)
            budget = TokenBucket(
                db, prefix=ns, rate=1, period=timedelta(minutes=1), burst=1
            )
            try:
                assert await counters.write(1, Counter(41)) == 1
                assert await counters.incr(1, "count") == 42
                assert await counters.get(1) == Counter(42)
                assert (await budget.take("smoke")).allowed
                assert not (await budget.take("smoke")).allowed
            finally:
                await counters.delete(1)
                await db.delete(f"{ns}:token:smoke")

    run(verify())
