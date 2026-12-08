from typing import Literal, cast

from redis.typing import EncodableT

from .._internal._store._base import Id, WireValue
from .._internal._store._values import T, Values


class Set(Values[T]):
    """An unordered set of stable Redis member IDs or codec values."""

    def _members(self, values: object, /) -> set[T]:
        return {self._decode(value) for value in cast(set[WireValue], values)}

    async def add(self, id: Id, /, *values: T) -> int:
        return (
            await self._db.sadd(self.key(id), *(self._encode(v) for v in values))
            if values
            else 0
        )

    async def remove(self, id: Id, /, *values: T) -> int:
        return (
            await self._db.srem(self.key(id), *(self._encode(v) for v in values))
            if values
            else 0
        )

    async def contains(self, id: Id, value: T, /) -> bool:
        return await self._db.sismember(self.key(id), self._encode(value))

    async def contains_many(self, id: Id, /, *values: T) -> list[bool]:
        if not values:
            return []
        return [
            bool(value)
            for value in cast(
                list[int | bool],
                await self._run(
                    "SMISMEMBER", self.key(id), *(self._encode(v) for v in values)
                ),
            )
        ]

    async def members(self, id: Id, /) -> set[T]:
        return self._members(await self._db.smembers(self.key(id)))

    async def count(self, id: Id, /) -> int:
        return await self._db.scard(self.key(id))

    async def random(self, id: Id, /) -> T | None:
        return self._value(await self._run("SRANDMEMBER", self.key(id)))

    async def random_many(self, id: Id, count: int, /) -> list[T]:
        return self._values(await self._run("SRANDMEMBER", self.key(id), count))

    async def pop(self, id: Id, /) -> T | None:
        return self._value(await self._run("SPOP", self.key(id)))

    async def pop_many(self, id: Id, count: int, /) -> set[T]:
        result = await self._run("SPOP", self.key(id), count)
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
        cursor, values = cast(
            tuple[int, list[WireValue]],
            await self._run("SSCAN", self.key(id), cursor, *options),
        )
        return cursor, self._values(values)

    async def move(self, source: Id, destination: Id, value: T, /) -> bool:
        return bool(
            await self._run(
                "SMOVE", self.key(source), self.key(destination), self._encode(value)
            )
        )

    async def union(self, id: Id, /, *others: Id) -> set[T]:
        return self._members(
            await self._db.sunion(self.key(id), *(self.key(k) for k in others))
        )

    async def intersection(self, id: Id, /, *others: Id) -> set[T]:
        return self._members(
            await self._db.sinter(self.key(id), *(self.key(k) for k in others))
        )

    async def difference(self, id: Id, /, *others: Id) -> set[T]:
        return self._members(
            await self._db.sdiff(self.key(id), *(self.key(k) for k in others))
        )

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
        return await self._int(
            command,
            self.key(destination),
            self.key(source),
            *(self.key(k) for k in others),
        )
