from typing import cast

from redis.typing import EncodableT

from .._internal._store._base import Bound, Id, WireValue
from .._internal._store._reply import info

Number = WireValue | int | float


class TDigest(Bound):
    """Numeric distribution sketch. The original observations are not retained."""

    async def create(self, id: Id, /, *, compression: int | None = None) -> bool:
        args = ("COMPRESSION", compression) if compression is not None else ()
        key = self.key(id)
        reply = await self._run("TDIGEST.CREATE", key, *args)
        return bool(reply)

    async def reset(self, id: Id, /) -> bool:
        key = self.key(id)
        reply = await self._run("TDIGEST.RESET", key)
        return bool(reply)

    async def add(self, id: Id, /, *values: float) -> bool:
        if not values:
            return True
        key = self.key(id)
        reply = await self._run("TDIGEST.ADD", key, *values)
        return bool(reply)

    async def quantile(self, id: Id, /, *quantiles: float) -> list[float]:
        return await self._floats("TDIGEST.QUANTILE", id, quantiles)

    async def cdf(self, id: Id, /, *values: float) -> list[float]:
        return await self._floats("TDIGEST.CDF", id, values)

    async def rank(self, id: Id, /, *values: float, reverse: bool = False) -> list[int]:
        command = "TDIGEST.REVRANK" if reverse else "TDIGEST.RANK"
        if not values:
            return []
        key = self.key(id)
        reply = await self._run(command, key, *values)
        return cast(list[int], reply)

    async def by_rank(
        self, id: Id, /, *ranks: int, reverse: bool = False
    ) -> list[float]:
        command = "TDIGEST.BYREVRANK" if reverse else "TDIGEST.BYRANK"
        return await self._floats(command, id, ranks)

    async def min(self, id: Id, /) -> float:
        key = self.key(id)
        reply = await self._run("TDIGEST.MIN", key)
        typed_value = cast(Number, reply)
        return float(typed_value)

    async def max(self, id: Id, /) -> float:
        key = self.key(id)
        reply = await self._run("TDIGEST.MAX", key)
        typed_value = cast(Number, reply)
        return float(typed_value)

    async def trimmed_mean(self, id: Id, low: float, high: float, /) -> float:
        key = self.key(id)
        reply = await self._run("TDIGEST.TRIMMED_MEAN", key, low, high)
        typed_value = cast(Number, reply)
        return float(typed_value)

    async def merge_to(
        self,
        destination: Id,
        source: Id,
        /,
        *others: Id,
        compression: int | None = None,
        override: bool = False,
    ) -> bool:
        args: list[EncodableT] = [
            self.key(destination),
            1 + len(others),
            self.key(source),
            *(self.key(k) for k in others),
        ]
        if compression is not None:
            args.extend(("COMPRESSION", compression))
        if override:
            args.append("OVERRIDE")
        reply = await self._run("TDIGEST.MERGE", *args)
        return bool(reply)

    async def info(self, id: Id, /) -> dict[str, int | float]:
        key = self.key(id)
        reply = await self._run("TDIGEST.INFO", key)
        return info(reply)

    async def _floats(
        self, command: str, id: Id, values: tuple[float, ...], /
    ) -> list[float]:
        if not values:
            return []
        key = self.key(id)
        reply = await self._run(command, key, *values)
        results = cast(list[Number], reply)
        return [float(value) for value in results]
