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
        return await self._db.lpush(self.key(id), *(self._encode(v) for v in values))

    async def push_right(self, id: Id, /, *values: T) -> int:
        return await self._db.rpush(self.key(id), *(self._encode(v) for v in values))

    async def pop_left(self, id: Id, /) -> T | None:
        return self._value(await self._db.lpop(self.key(id)))

    async def pop_right(self, id: Id, /) -> T | None:
        return self._value(await self._db.rpop(self.key(id)))

    async def pop_many(self, id: Id, count: int, /, *, side: Side = "LEFT") -> list[T]:
        result = await self._run(
            "LPOP" if side == "LEFT" else "RPOP", self.key(id), count
        )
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
        return await self._int(
            "LINSERT", self.key(id), where, self._encode(pivot), self._encode(value)
        )

    async def get(self, id: Id, index: int, /) -> T | None:
        return self._value(await self._db.lindex(self.key(id), index))

    async def write(self, id: Id, index: int, value: T, /) -> bool:
        return bool(await self._run("LSET", self.key(id), index, self._encode(value)))

    async def range(self, id: Id, start: int = 0, end: int = -1, /) -> list[T]:
        return self._values(await self._db.lrange(self.key(id), start, end))

    async def trim(self, id: Id, start: int, end: int, /) -> bool:
        return await self._db.ltrim(self.key(id), start, end)

    async def remove(self, id: Id, value: T, /, *, count: int = 0) -> int:
        return await self._int("LREM", self.key(id), count, self._encode(value))

    async def length(self, id: Id, /) -> int:
        return await self._db.llen(self.key(id))

    async def move(
        self,
        source: Id,
        destination: Id,
        /,
        *,
        source_side: Side = "RIGHT",
        destination_side: Side = "LEFT",
    ) -> T | None:
        return self._value(
            await self._run(
                "LMOVE",
                self.key(source),
                self.key(destination),
                source_side,
                destination_side,
            )
        )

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
        return self._value(
            await self._run(
                "BLMOVE",
                self.key(source),
                self.key(destination),
                source_side,
                destination_side,
                timeout,
            )
        )

    async def blocking_pop(
        self,
        id: Id,
        /,
        *others: Id,
        timeout: float,
        side: Side = "LEFT",
    ) -> ListItem[T] | None:
        result = await self._run(
            "BLPOP" if side == "LEFT" else "BRPOP",
            self.key(id),
            *(self.key(other) for other in others),
            timeout,
        )
        if result is None:
            return None
        key, value = cast(tuple[WireValue, WireValue], result)
        return ListItem(key, self._decode(value))
