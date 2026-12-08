from collections.abc import AsyncIterator, Mapping
from typing import TypeVar, cast

from redis.typing import EncodableT, FieldT

from .._internal._store._base import Id, WireValue
from .._internal._store._hash_expiry import HashFieldExpiry
from .._internal._store._records import Fields, T

F = TypeVar("F", bound=FieldT)


class Hash(HashFieldExpiry[T]):
    """Read or merge a flat record using native hash fields."""

    async def get(self, id: Id, /) -> T | None:
        fields = await self._db.hgetall(self.key(id))
        return self._decode(cast(Fields, fields)) if fields else None

    async def write(self, id: Id, record: T, /) -> int:
        return await self._db.hset(self.key(id), self._write_fields(record))

    async def patch(self, id: Id, /, **fields: object) -> int:
        return await self.write_fields(id, self._patch(fields))

    async def write_fields(self, id: Id, fields: Mapping[F, EncodableT], /) -> int:
        """Write native scalar fields without applying the model codec."""
        if not fields:
            raise ValueError("A write requires at least one stored field.")
        return await self._db.hset(self.key(id), fields)

    async def read_fields(
        self, id: Id, /, *fields: WireValue
    ) -> list[WireValue | None]:
        return (
            cast(list[WireValue | None], await self._db.hmget(self.key(id), fields))
            if fields
            else []
        )

    async def get_field(self, id: Id, field: WireValue, /) -> WireValue | None:
        return await self._db.hget(self.key(id), field)

    async def has_field(self, id: Id, field: WireValue, /) -> bool:
        return await self._db.hexists(self.key(id), field)

    async def unset(self, id: Id, /, *fields: WireValue) -> int:
        return await self._db.hdel(self.key(id), *fields) if fields else 0

    async def set_if_absent(self, id: Id, field: str, value: object, /) -> bool:
        return bool(
            await self._run("HSETNX", self.key(id), field, self._field(field, value))
        )

    async def incr(self, id: Id, field: str, amount: int = 1, /) -> int:
        self._number_field(field, int)
        return await self._db.hincrby(self.key(id), field, amount)

    async def incr_float(self, id: Id, field: str, amount: float = 1, /) -> float:
        self._number_field(field, float)
        result = await self._run("HINCRBYFLOAT", self.key(id), field, amount)
        return float(cast(float | WireValue, result))

    async def scan(
        self,
        id: Id,
        cursor: int = 0,
        /,
        *,
        match: WireValue | None = None,
        count: int | None = None,
    ) -> tuple[int, Fields]:
        return cast(
            tuple[int, Fields],
            await self._db.hscan(self.key(id), cursor, match=match, count=count),
        )

    async def items(
        self, id: Id, /, *, match: WireValue | None = None, count: int | None = None
    ) -> AsyncIterator[tuple[WireValue, WireValue]]:
        cursor = 0
        while True:
            cursor, fields = await self.scan(id, cursor, match=match, count=count)
            for item in fields.items():
                yield item
            if not cursor:
                return
