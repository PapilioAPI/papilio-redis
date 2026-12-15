from collections.abc import Sequence
from dataclasses import dataclass
from datetime import timedelta
from typing import cast

from .._internal._algo._script import Script
from .._internal._algo._shared import AlgoClient, check_units, duration_ms

_MULTI = Script("multi.lua")
_MAX_RULES = 16


@dataclass(frozen=True, slots=True)
class FixedQuota:
    limit: int
    period: timedelta


@dataclass(frozen=True, slots=True)
class MultiDecision:
    """The combined result and remaining units in each rule's input order."""

    allowed: bool
    remaining: tuple[int, ...]
    retry_after_ms: int


class MultiLimit:
    """Enforce several first-hit fixed windows as one atomic policy."""

    def __init__(
        self, db: AlgoClient, /, *, prefix: str, quotas: Sequence[FixedQuota]
    ) -> None:
        if not prefix or not 1 <= len(quotas) <= _MAX_RULES:
            raise ValueError(f"A prefix and one to {_MAX_RULES} quotas are required.")
        config: list[int] = []
        for quota in quotas:
            if quota.limit < 1:
                raise ValueError("Every quota limit must be positive.")
            length = duration_ms(quota.period)
            check_units(quota.limit, length)
            config.extend((quota.limit, length))
        self._db = db
        self._prefix = f"{prefix}:multi:"
        self._max_cost = min(config[::2])
        self._config = tuple(config)

    async def take(self, subject: str, /, *, cost: int = 1) -> MultiDecision:
        """Charge every quota, or leave all of them unchanged."""
        if not 1 <= cost <= self._max_cost:
            raise ValueError("The cost must fit every quota.")
        key = self._prefix + subject
        reply = await _MULTI.run(self._db, key, (cost, *self._config))
        wait, *remaining = cast(list[int], reply)
        items = tuple(remaining)
        return MultiDecision(wait == 0, items, wait)
