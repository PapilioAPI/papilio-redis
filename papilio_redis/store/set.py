from typing import Literal, cast

from redis.typing import EncodableT

from .._internal._store._base import Id, WireValue
from .._internal._store._values import T, Values


class Set(Values[T]):
    """An unordered set of stable Redis member IDs or codec values."""

    def _members(self, values: object, /) -> set[T]:
        return {self._decode(value) for value in cast(set[WireValue], values)}

    async def add(self, id: Id, /, *values: T) -> int:
        if not values:
            return 0
        key = self.key(id)
        return await self._db.sadd(key, *(self._encode(v) for v in values))

    async def remove(self, id: Id, /, *values: T) -> int:
        if not values:
            return 0
        key = self.key(id)
        return await self._db.srem(key, *(self._encode(v) for v in values))

    async def contains(self, id: Id, value: T, /) -> bool:
        key = self.key(id)
        encoded_value = self._encode(value)
        return await self._db.sismember(key, encoded_value)

    async def contains_many(self, id: Id, /, *values: T) -> list[bool]:
        if not values:
            return []
        key = self.key(id)
        reply = await self._run("SMISMEMBER", key, *(self._encode(v) for v in values))
        results = cast(list[int | bool], reply)
        return [bool(value) for value in results]

    async def members(self, id: Id, /) -> set[T]:
        key = self.key(id)
        reply = await self._db.smembers(key)
        return self._members(reply)

    async def count(self, id: Id, /) -> int:
        key = self.key(id)
        return await self._db.scard(key)

    async def random(self, id: Id, /) -> T | None:
        key = self.key(id)
        reply = await self._run("SRANDMEMBER", key)
        return self._value(reply)

    async def random_many(self, id: Id, count: int, /) -> list[T]:
        key = self.key(id)
        reply = await self._run("SRANDMEMBER", key, count)
        return self._values(reply)

    async def pop(self, id: Id, /) -> T | None:
        key = self.key(id)
        reply = await self._run("SPOP", key)
        return self._value(reply)

    async def pop_many(self, id: Id, count: int, /) -> set[T]:
        key = self.key(id)
        result = await self._run("SPOP", key, count)
        return self._members(result) if result else set()

    async def scan(
        self,
        id: Id,
        cursor: int = 0,
        /,
        *,
        match: WireValue | None = None,
        count: int | None = None,
    ) -> tuple[int, list[T]]:
        options: list[EncodableT] = []
        if match is not None:
            options.extend(("MATCH", match))
        if count is not None:
            options.extend(("COUNT", count))
        key = self.key(id)
        reply = await self._run("SSCAN", key, cursor, *options)
        cursor, values = cast(tuple[int, list[WireValue]], reply)
        return cursor, self._values(values)

    async def move(self, source: Id, destination: Id, value: T, /) -> bool:
        source_key = self.key(source)
        destination_key = self.key(destination)
        encoded_value = self._encode(value)
        reply = await self._run("SMOVE", source_key, destination_key, encoded_value)
        return bool(reply)

    async def union(self, id: Id, /, *others: Id) -> set[T]:
        key = self.key(id)
        reply = await self._db.sunion(key, *(self.key(k) for k in others))
        return self._members(reply)

    async def intersection(self, id: Id, /, *others: Id) -> set[T]:
        key = self.key(id)
        reply = await self._db.sinter(key, *(self.key(k) for k in others))
        return self._members(reply)

    async def difference(self, id: Id, /, *others: Id) -> set[T]:
        key = self.key(id)
        reply = await self._db.sdiff(key, *(self.key(k) for k in others))
        return self._members(reply)

    async def combine_to(
        self,
        destination: Id,
        source: Id,
        /,
        *others: Id,
        operation: Literal["union", "intersection", "difference"],
    ) -> int:
        command = {
            "union": "SUNIONSTORE",
            "intersection": "SINTERSTORE",
            "difference": "SDIFFSTORE",
        }[operation]
        destination_key = self.key(destination)
        source_key = self.key(source)
        return await self._int(
            command, destination_key, source_key, *(self.key(k) for k in others)
        )
