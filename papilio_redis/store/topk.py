from collections.abc import Mapping
from dataclasses import dataclass
from typing import cast

from .._internal._store._base import Bound, Id, MemberId, WireValue
from .._internal._store._reply import info, wire_map


@dataclass(frozen=True, slots=True)
class Frequency:
    member: WireValue
    count: int


class TopK(Bound):
    """Approximate most frequent members."""

    async def reserve(
        self,
        id: Id,
        k: int,
        /,
        *,
        width: int = 8,
        depth: int = 7,
        decay: float = 0.9,
    ) -> bool:
        return bool(
            await self._run("TOPK.RESERVE", self.key(id), k, width, depth, decay)
        )

    async def add(self, id: Id, /, *members: WireValue) -> list[WireValue | None]:
        return (
            cast(
                list[WireValue | None],
                await self._run("TOPK.ADD", self.key(id), *members),
            )
            if members
            else []
        )

    async def incr(
        self, id: Id, counts: Mapping[MemberId, int], /
    ) -> list[WireValue | None]:
        args = (token for item in counts.items() for token in item)
        return (
            cast(
                list[WireValue | None],
                await self._run("TOPK.INCRBY", self.key(id), *args),
            )
            if counts
            else []
        )

    async def query(self, id: Id, /, *members: WireValue) -> list[bool]:
        return (
            [
                bool(v)
                for v in cast(
                    list[int], await self._run("TOPK.QUERY", self.key(id), *members)
                )
            ]
            if members
            else []
        )

    async def members(self, id: Id, /) -> list[WireValue]:
        return cast(list[WireValue], await self._run("TOPK.LIST", self.key(id)))

    async def counts(self, id: Id, /) -> list[Frequency]:
        raw = await self._run("TOPK.LIST", self.key(id), "WITHCOUNT")
        return [
            Frequency(member, cast(int, count))
            for member, count in wire_map(raw).items()
        ]

    async def info(self, id: Id, /) -> dict[str, int | float]:
        return info(await self._run("TOPK.INFO", self.key(id)))
