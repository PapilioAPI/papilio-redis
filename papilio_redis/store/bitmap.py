from typing import Literal, cast

from .._internal._store._base import Bound, Id

Bit = Literal[0, 1]
Unit = Literal["BIT", "BYTE"]


class Bitmap(Bound):
    """Native bit offsets in a Redis string."""

    async def get(self, id: Id, offset: int, /) -> Bit:
        key = self.key(id)
        reply = await self._db.getbit(key, offset)
        return cast(Bit, reply)

    async def write(self, id: Id, offset: int, bit: Bit, /) -> Bit:
        key = self.key(id)
        reply = await self._db.setbit(key, offset, bit)
        return cast(Bit, reply)

    async def count(
        self,
        id: Id,
        start: int | None = None,
        end: int | None = None,
        /,
        *,
        unit: Unit | None = None,
    ) -> int:
        key = self.key(id)
        return await self._db.bitcount(key, start, end, mode=unit)

    async def position(
        self,
        id: Id,
        bit: Bit,
        start: int | None = None,
        end: int | None = None,
        /,
        *,
        unit: Unit | None = None,
    ) -> int:
        key = self.key(id)
        if start is None:
            if end is not None or unit is not None:
                raise ValueError("An end or unit requires a start.")
            return await self._int("BITPOS", key, bit)
        if end is None:
            if unit is not None:
                raise ValueError("A unit requires both start and end.")
            return await self._int("BITPOS", key, bit, start)
        return await self._int(
            "BITPOS", key, bit, start, end, *((unit,) if unit else ())
        )

    async def combine_to(
        self,
        destination: Id,
        source: Id,
        /,
        *others: Id,
        operation: Literal["AND", "OR", "XOR", "NOT", "DIFF", "DIFF1", "ANDOR", "ONE"],
    ) -> int:
        destination_key = self.key(destination)
        source_key = self.key(source)
        return await self._int(
            "BITOP",
            operation,
            destination_key,
            source_key,
            *(self.key(k) for k in others),
        )
