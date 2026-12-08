from datetime import timedelta

from .._internal._algo._rate import Decision, decision
from .._internal._algo._script import Script
from .._internal._algo._shared import AlgoClient, check_units, duration_ms

_LOG = Script("log.lua")


class SlidingLog:
    """Limit the exact weight of admitted calls in the last period."""

    def __init__(
        self, db: AlgoClient, /, *, prefix: str, limit: int, period: timedelta
    ) -> None:
        if not prefix or limit < 1:
            raise ValueError("A prefix and positive limit are required.")
        length = duration_ms(period)
        check_units(limit, length)
        self._db = db
        self._prefix = f"{prefix}:log:"
        self._limit = limit
        self._period_ms = length

    async def take(self, subject: str, /, *, cost: int = 1) -> Decision:
        """Charge the full cost only when it fits the rolling quota."""
        if not 1 <= cost <= self._limit:
            raise ValueError("The cost must be between one and the window limit.")
        key = self._prefix + subject
        args = self._limit, self._period_ms, cost
        reply = await _LOG.run(self._db, key, args)
        return decision(reply, self._limit)
