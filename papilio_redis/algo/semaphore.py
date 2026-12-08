"""Bound the number of active leases shared by workers."""

from dataclasses import dataclass
from datetime import timedelta
from uuid import uuid4

from .._internal._algo._script import Script
from .._internal._algo._shared import AlgoClient, check_units, duration_ms

_ACQUIRE = Script("semaphore.lua")


@dataclass(frozen=True, slots=True)
class Permit:
    """The subject and unique identifier for one acquired lease."""

    subject: str
    id: str


class Semaphore:
    """Acquire expiring permits without waiting or renewing them in the background."""

    def __init__(
        self, db: AlgoClient, /, *, prefix: str, limit: int, ttl: timedelta
    ) -> None:
        if not prefix or limit < 1:
            raise ValueError("A prefix and positive permit limit are required.")
        length = duration_ms(ttl)
        check_units(limit, length)
        self._db = db
        self._prefix = f"{prefix}:semaphore:"
        self._limit = limit
        self._ttl = length

    async def try_acquire(self, subject: str, /) -> Permit | None:
        """Return a new permit, or None when all permits are in use."""
        token = uuid4().hex
        key = self._prefix + subject
        result = await _ACQUIRE.run(self._db, key, (self._limit, self._ttl, token))
        return Permit(subject, token) if result == 1 else None

    async def release(self, permit: Permit, /) -> bool:
        """Remove this permit without releasing a more recent acquisition."""
        key = self._prefix + permit.subject
        removed = await self._db.zrem(key, permit.id)
        return removed == 1


__all__ = ["Permit", "Semaphore"]
