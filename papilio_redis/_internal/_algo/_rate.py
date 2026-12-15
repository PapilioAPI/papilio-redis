from dataclasses import dataclass
from datetime import timedelta
from typing import ClassVar, cast

from ._script import Script
from ._shared import AlgoClient, check_units, duration_ms


@dataclass(frozen=True, slots=True)
class Decision:
    """Admission, quota capacity, whole units left, and time until retry."""

    allowed: bool
    limit: int
    remaining: int
    retry_after_ms: int


def decision(reply: object, limit: int, /) -> Decision:
    allowed, remaining, retry_after_ms = cast(list[int], reply)
    flag = bool(allowed)
    return Decision(flag, limit, remaining, retry_after_ms)


class WindowPolicy:
    _name: ClassVar[str]
    _script: ClassVar[Script]

    def __init__(
        self,
        db: AlgoClient,
        /,
        *,
        prefix: str,
        limit: int,
        period: timedelta,
    ) -> None:
        length = duration_ms(period)
        if not prefix or limit < 1:
            raise ValueError("A prefix and positive limit are required.")
        check_units(limit * length)
        self._db = db
        self._prefix = f"{prefix}:{self._name}:"
        self._limit = limit
        self._period_ms = length

    async def take(self, subject: str, /, *, cost: int = 1) -> Decision:
        """Consume quota only when the full cost fits the current policy."""
        if not 1 <= cost <= self._limit:
            raise ValueError("The cost must be between one and the window limit.")
        key = self._prefix + subject
        args = self._limit, self._period_ms, cost
        reply = await self._script.run(self._db, key, args)
        return decision(reply, self._limit)
