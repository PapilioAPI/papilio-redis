from collections.abc import Mapping, Sequence
from typing import cast

from redis.typing import EncodableT

from .._internal._store._base import Bound, Id, MemberId, WireValue
from .._internal._store._reply import info


class CMS(Bound):
    """Count-min sketch for approximate frequencies."""

    async def create(self, id: Id, width: int, depth: int, /) -> bool:
        key = self.key(id)
        reply = await self._run("CMS.INITBYDIM", key, width, depth)
        return bool(reply)

    async def create_by_probability(
        self, id: Id, error: float, probability: float, /
    ) -> bool:
        key = self.key(id)
        reply = await self._run("CMS.INITBYPROB", key, error, probability)
        return bool(reply)

    async def incr(self, id: Id, values: Mapping[MemberId, int], /) -> list[int]:
        args = (token for item in values.items() for token in item)
        if not values:
            return []
        key = self.key(id)
        reply = await self._run("CMS.INCRBY", key, *args)
        return cast(list[int], reply)

    async def query(self, id: Id, /, *members: WireValue) -> list[int]:
        if not members:
            return []
        key = self.key(id)
        reply = await self._run("CMS.QUERY", key, *members)
        return cast(list[int], reply)

    async def merge_to(
        self,
        destination: Id,
        source: Id,
        /,
        *others: Id,
        weights: Sequence[int] | None = None,
    ) -> bool:
        args: list[EncodableT] = [
            self.key(destination),
            1 + len(others),
            self.key(source),
            *(self.key(k) for k in others),
        ]
        if weights is not None:
            if len(weights) != 1 + len(others):
                raise ValueError("Provide one weight per source.")
            args.extend(("WEIGHTS", *weights))
        reply = await self._run("CMS.MERGE", *args)
        return bool(reply)

    async def info(self, id: Id, /) -> dict[str, int | float]:
        key = self.key(id)
        reply = await self._run("CMS.INFO", key)
        return info(reply)
