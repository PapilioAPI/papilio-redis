from collections.abc import Mapping
from dataclasses import dataclass
from typing import Generic, cast

from .._internal._store._base import Id, WireValue
from .._internal._store._values import T, Values


@dataclass(frozen=True, slots=True)
class ArrayItem(Generic[T]):
    index: int
    value: T


class Array(Values[T]):
    """Sparse arrays on Redis 8.8 and later."""

    async def get(self, id: Id, index: int, /) -> T | None:
        return self._value(await self._run("ARGET", self.key(id), index))

    async def get_many(self, id: Id, /, *indexes: int) -> list[T | None]:
        if not indexes:
            return []
        rows = cast(
            list[WireValue | None], await self._run("ARMGET", self.key(id), *indexes)
        )
        return [self._value(value) for value in rows]

    async def range(self, id: Id, start: int, end: int, /) -> list[T | None]:
        rows = cast(
            list[WireValue | None],
            await self._run("ARGETRANGE", self.key(id), start, end),
        )
        return [self._value(value) for value in rows]

    async def write(self, id: Id, index: int, value: T, /, *others: T) -> int:
        return await self._int(
            "ARSET",
            self.key(id),
            index,
            self._encode(value),
            *(self._encode(v) for v in others),
        )

    async def write_many(self, id: Id, values: Mapping[int, T], /) -> int:
        return (
            await self._int(
                "ARMSET",
                self.key(id),
                *(token for i, v in values.items() for token in (i, self._encode(v))),
            )
            if values
            else 0
        )

    async def insert(self, id: Id, value: T, /, *others: T) -> int:
        return await self._int(
            "ARINSERT",
            self.key(id),
            self._encode(value),
            *(self._encode(v) for v in others),
        )

    async def length(self, id: Id, /) -> int:
        return await self._int("ARLEN", self.key(id))

    async def count(self, id: Id, /) -> int:
        return await self._int("ARCOUNT", self.key(id))

    async def remove(self, id: Id, /, *indexes: int) -> int:
        return await self._int("ARDEL", self.key(id), *indexes) if indexes else 0

    async def remove_range(self, id: Id, start: int, end: int, /) -> int:
        return await self._int("ARDELRANGE", self.key(id), start, end)

    async def scan(
        self,
        id: Id,
        start: int,
        end: int,
        /,
        *,
        limit: int | None = None,
    ) -> list[ArrayItem[T]]:
        options = ("LIMIT", limit) if limit is not None else ()
        rows = cast(
            list[tuple[int, WireValue]],
            await self._run("ARSCAN", self.key(id), start, end, *options),
        )
        return [ArrayItem(index, self._decode(value)) for index, value in rows]
