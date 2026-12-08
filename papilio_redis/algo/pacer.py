from dataclasses import dataclass
from datetime import timedelta
from typing import cast

from .._internal._algo._script import Script
from .._internal._algo._shared import AlgoClient, check_units, duration_ms

_RESERVE = Script("pacer.lua")


@dataclass(frozen=True, slots=True)
class Reservation:
    allowed: bool
    delay_ms: int
    retry_after_ms: int


class Pacer:
    """Reserve evenly spaced starts with a bounded delay, without sleeping."""

    def __init__(
        self,
        db: AlgoClient,
        /,
        *,
        prefix: str,
        interval: timedelta,
        max_delay: timedelta,
    ) -> None:
        if not prefix:
            raise ValueError("A prefix is required.")
        spacing = duration_ms(interval)
        delay = duration_ms(max_delay) if max_delay else 0
        check_units(spacing + delay)
        self._db = db
        self._prefix = f"{prefix}:pace:"
        self._args = spacing, delay

    async def reserve(self, subject: str, /) -> Reservation:
        """Take the next slot if it falls within the configured maximum delay."""
        key = self._prefix + subject
        reply = await _RESERVE.run(self._db, key, self._args)
        allowed, delay = cast(list[int], reply)
        if allowed:
            return Reservation(True, delay, 0)
        return Reservation(False, 0, delay)
