from typing import Generic, Literal, NamedTuple, cast

from .._internal._store._base import Id, WireValue
from .._internal._store._values import T, Values

Side = Literal["LEFT", "RIGHT"]


class ListItem(NamedTuple, Generic[T]):
    key: WireValue
    value: T


class List(Values[T]):
    """Native ordered values. Explicit blocking methods use the borrowed client."""

    async def push_left(self, id: Id, /, *values: T) -> int:
        key = self.key(id)
        return await self._db.lpush(key, *(self._encode(v) for v in values))

    async def push_right(self, id: Id, /, *values: T) -> int:
        key = self.key(id)
        return await self._db.rpush(key, *(self._encode(v) for v in values))

    async def pop_left(self, id: Id, /) -> T | None:
        key = self.key(id)
        reply = await self._db.lpop(key)
        return self._value(reply)

    async def pop_right(self, id: Id, /) -> T | None:
        key = self.key(id)
        reply = await self._db.rpop(key)
        return self._value(reply)

    async def pop_many(self, id: Id, count: int, /, *, side: Side = "LEFT") -> list[T]:
        key = self.key(id)
        result = await self._run("LPOP" if side == "LEFT" else "RPOP", key, count)
        return self._values(result) if result is not None else []

    async def insert(
        self,
        id: Id,
        pivot: T,
        value: T,
        /,
        *,
        where: Literal["BEFORE", "AFTER"] = "AFTER",
    ) -> int:
        key = self.key(id)
        encoded_pivot = self._encode(pivot)
        encoded_value = self._encode(value)
        return await self._int("LINSERT", key, where, encoded_pivot, encoded_value)

    async def get(self, id: Id, index: int, /) -> T | None:
        key = self.key(id)
        reply = await self._db.lindex(key, index)
        return self._value(reply)

    async def write(self, id: Id, index: int, value: T, /) -> bool:
        key = self.key(id)
        encoded_value = self._encode(value)
        reply = await self._run("LSET", key, index, encoded_value)
        return bool(reply)

    async def range(self, id: Id, start: int = 0, end: int = -1, /) -> list[T]:
        key = self.key(id)
        reply = await self._db.lrange(key, start, end)
        return self._values(reply)

    async def trim(self, id: Id, start: int, end: int, /) -> bool:
        key = self.key(id)
        return await self._db.ltrim(key, start, end)

    async def remove(self, id: Id, value: T, /, *, count: int = 0) -> int:
        key = self.key(id)
        encoded_value = self._encode(value)
        return await self._int("LREM", key, count, encoded_value)

    async def length(self, id: Id, /) -> int:
        key = self.key(id)
        return await self._db.llen(key)

    async def move(
        self,
        source: Id,
        destination: Id,
        /,
        *,
        source_side: Side = "RIGHT",
        destination_side: Side = "LEFT",
    ) -> T | None:
        source_key = self.key(source)
        destination_key = self.key(destination)
        reply = await self._run(
            "LMOVE", source_key, destination_key, source_side, destination_side
        )
        return self._value(reply)

    async def blocking_move(
        self,
        source: Id,
        destination: Id,
        /,
        *,
        timeout: float,
        source_side: Side = "RIGHT",
        destination_side: Side = "LEFT",
    ) -> T | None:
        source_key = self.key(source)
        destination_key = self.key(destination)
        reply = await self._run(
            "BLMOVE",
            source_key,
            destination_key,
            source_side,
            destination_side,
            timeout,
        )
        return self._value(reply)

    async def blocking_pop(
        self,
        id: Id,
        /,
        *others: Id,
        timeout: float,
        side: Side = "LEFT",
    ) -> ListItem[T] | None:
        store_key = self.key(id)
        result = await self._run(
            "BLPOP" if side == "LEFT" else "BRPOP",
            store_key,
            *(self.key(other) for other in others),
            timeout,
        )
        if result is None:
            return None
        key, value = cast(tuple[WireValue, WireValue], result)
        decoded = self._decode(value)
        return ListItem(key, decoded)
