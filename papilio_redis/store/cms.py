from collections.abc import Mapping, Sequence
from typing import cast

from redis.typing import EncodableT

from .._internal._store._base import Bound, Id, MemberId, WireValue
from .._internal._store._reply import info


class CMS(Bound):
    """Count-min sketch for approximate frequencies."""

    async def create(self, id: Id, width: int, depth: int, /) -> bool:
        return bool(await self._run("CMS.INITBYDIM", self.key(id), width, depth))

    async def create_by_probability(
        self, id: Id, error: float, probability: float, /
    ) -> bool:
        return bool(await self._run("CMS.INITBYPROB", self.key(id), error, probability))

    async def incr(self, id: Id, values: Mapping[MemberId, int], /) -> list[int]:
        args = (token for item in values.items() for token in item)
        return (
            cast(list[int], await self._run("CMS.INCRBY", self.key(id), *args))
            if values
            else []
        )

    async def query(self, id: Id, /, *members: WireValue) -> list[int]:
        return (
            cast(list[int], await self._run("CMS.QUERY", self.key(id), *members))
            if members
            else []
        )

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
        return bool(await self._run("CMS.MERGE", *args))

    async def info(self, id: Id, /) -> dict[str, int | float]:
        return info(await self._run("CMS.INFO", self.key(id)))
