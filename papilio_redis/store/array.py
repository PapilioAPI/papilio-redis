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
        key = self.key(id)
        reply = await self._run("ARGET", key, index)
        return self._value(reply)

    async def get_many(self, id: Id, /, *indexes: int) -> list[T | None]:
        if not indexes:
            return []
        key = self.key(id)
        reply = await self._run("ARMGET", key, *indexes)
        rows = cast(list[WireValue | None], reply)
        return [self._value(value) for value in rows]

    async def range(self, id: Id, start: int, end: int, /) -> list[T | None]:
        key = self.key(id)
        reply = await self._run("ARGETRANGE", key, start, end)
        rows = cast(list[WireValue | None], reply)
        return [self._value(value) for value in rows]

    async def write(self, id: Id, index: int, value: T, /, *others: T) -> int:
        key = self.key(id)
        encoded_value = self._encode(value)
        return await self._int(
            "ARSET", key, index, encoded_value, *(self._encode(v) for v in others)
        )

    async def write_many(self, id: Id, values: Mapping[int, T], /) -> int:
        if not values:
            return 0
        key = self.key(id)
        return await self._int(
            "ARMSET",
            key,
            *(token for i, v in values.items() for token in (i, self._encode(v))),
        )

    async def insert(self, id: Id, value: T, /, *others: T) -> int:
        key = self.key(id)
        encoded_value = self._encode(value)
        return await self._int(
            "ARINSERT", key, encoded_value, *(self._encode(v) for v in others)
        )

    async def length(self, id: Id, /) -> int:
        key = self.key(id)
        return await self._int("ARLEN", key)

    async def count(self, id: Id, /) -> int:
        key = self.key(id)
        return await self._int("ARCOUNT", key)

    async def remove(self, id: Id, /, *indexes: int) -> int:
        if not indexes:
            return 0
        key = self.key(id)
        return await self._int("ARDEL", key, *indexes)

    async def remove_range(self, id: Id, start: int, end: int, /) -> int:
        key = self.key(id)
        return await self._int("ARDELRANGE", key, start, end)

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
        key = self.key(id)
        reply = await self._run("ARSCAN", key, start, end, *options)
        rows = cast(list[tuple[int, WireValue]], reply)
        items: list[ArrayItem[T]] = []
        for index, value in rows:
            decoded = self._decode(value)
            item = ArrayItem(index, decoded)
            items.append(item)
        return items
