"""Claim an event key once within a TTL."""

from datetime import timedelta

from .._internal._algo._shared import AlgoClient, duration_ms


async def claim(db: AlgoClient, key: str, /, *, ttl: timedelta) -> bool:
    """Claim an unused key. This does not mark the work as completed."""
    length = duration_ms(ttl)
    result = await db.set(key, b"1", nx=True, px=length)
    return result is True


__all__ = ["claim"]
