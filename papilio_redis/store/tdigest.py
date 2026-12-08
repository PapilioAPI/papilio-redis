from typing import cast

from redis.typing import EncodableT

from .._internal._store._base import Bound, Id, WireValue
from .._internal._store._reply import info

Number = WireValue | int | float


class TDigest(Bound):
    """Numeric distribution sketch. The original observations are not retained."""

    async def create(self, id: Id, /, *, compression: int | None = None) -> bool:
        args = ("COMPRESSION", compression) if compression is not None else ()
        return bool(await self._run("TDIGEST.CREATE", self.key(id), *args))

    async def reset(self, id: Id, /) -> bool:
        return bool(await self._run("TDIGEST.RESET", self.key(id)))

    async def add(self, id: Id, /, *values: float) -> bool:
        return not values or bool(await self._run("TDIGEST.ADD", self.key(id), *values))

    async def quantile(self, id: Id, /, *quantiles: float) -> list[float]:
        return await self._floats("TDIGEST.QUANTILE", id, quantiles)

    async def cdf(self, id: Id, /, *values: float) -> list[float]:
        return await self._floats("TDIGEST.CDF", id, values)

    async def rank(self, id: Id, /, *values: float, reverse: bool = False) -> list[int]:
        command = "TDIGEST.REVRANK" if reverse else "TDIGEST.RANK"
        return (
            cast(list[int], await self._run(command, self.key(id), *values))
            if values
            else []
        )

    async def by_rank(
        self, id: Id, /, *ranks: int, reverse: bool = False
    ) -> list[float]:
        command = "TDIGEST.BYREVRANK" if reverse else "TDIGEST.BYRANK"
        return await self._floats(command, id, ranks)

    async def min(self, id: Id, /) -> float:
        return float(cast(Number, await self._run("TDIGEST.MIN", self.key(id))))

    async def max(self, id: Id, /) -> float:
        return float(cast(Number, await self._run("TDIGEST.MAX", self.key(id))))

    async def trimmed_mean(self, id: Id, low: float, high: float, /) -> float:
        return float(
            cast(
                Number, await self._run("TDIGEST.TRIMMED_MEAN", self.key(id), low, high)
            )
        )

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
        return bool(await self._run("TDIGEST.MERGE", *args))

    async def info(self, id: Id, /) -> dict[str, int | float]:
        return info(await self._run("TDIGEST.INFO", self.key(id)))

    async def _floats(
        self, command: str, id: Id, values: tuple[float, ...], /
    ) -> list[float]:
        return (
            [
                float(v)
                for v in cast(
                    list[Number], await self._run(command, self.key(id), *values)
                )
            ]
            if values
            else []
        )
