from datetime import timedelta

from .._internal._algo._rate import Decision, decision
from .._internal._algo._script import Script
from .._internal._algo._shared import AlgoClient, check_units, duration_ms

_TOKEN = Script("token.lua")


class TokenBucket:
    """Share a bounded burst and continuously refilled quota between workers."""

    def __init__(
        self,
        db: AlgoClient,
        /,
        *,
        prefix: str,
        rate: int,
        period: timedelta,
        burst: int,
    ) -> None:
        length = duration_ms(period)
        if not prefix or rate < 1 or burst < 1:
            raise ValueError(
                "A prefix, positive rate, and positive burst are required."
            )
        capacity = length * burst
        check_units(rate, capacity)
        self._db = db
        self._prefix = f"{prefix}:token:"
        self._period_ms = length
        self._burst = burst
        self._policy = rate, length, capacity

    async def take(self, subject: str, /, *, cost: int = 1) -> Decision:
        """Consume tokens only when the full cost fits the current bucket."""
        if not 1 <= cost <= self._burst:
            raise ValueError("The cost must be between one and the burst capacity.")
        key = self._prefix + subject
        args = (*self._policy, self._period_ms * cost)
        reply = await _TOKEN.run(self._db, key, args)
        return decision(reply, self._burst)
