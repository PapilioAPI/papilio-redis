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
        key = self.key(id)
        reply = await self._run("TOPK.RESERVE", key, k, width, depth, decay)
        return bool(reply)

    async def add(self, id: Id, /, *members: WireValue) -> list[WireValue | None]:
        if not members:
            return []
        key = self.key(id)
        reply = await self._run("TOPK.ADD", key, *members)
        return cast(list[WireValue | None], reply)

    async def incr(
        self, id: Id, counts: Mapping[MemberId, int], /
    ) -> list[WireValue | None]:
        args = (token for item in counts.items() for token in item)
        if not counts:
            return []
        key = self.key(id)
        reply = await self._run("TOPK.INCRBY", key, *args)
        return cast(list[WireValue | None], reply)

    async def query(self, id: Id, /, *members: WireValue) -> list[bool]:
        if not members:
            return []
        key = self.key(id)
        reply = await self._run("TOPK.QUERY", key, *members)
        results = cast(list[int], reply)
        return [bool(value) for value in results]

    async def members(self, id: Id, /) -> list[WireValue]:
        key = self.key(id)
        reply = await self._run("TOPK.LIST", key)
        return cast(list[WireValue], reply)

    async def counts(self, id: Id, /) -> list[Frequency]:
        key = self.key(id)
        raw = await self._run("TOPK.LIST", key, "WITHCOUNT")
        counts = wire_map(raw)
        frequencies = cast(Mapping[WireValue, int], counts)
        return [Frequency(member, count) for member, count in frequencies.items()]

    async def info(self, id: Id, /) -> dict[str, int | float]:
        key = self.key(id)
        reply = await self._run("TOPK.INFO", key)
        return info(reply)
