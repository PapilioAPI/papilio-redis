from collections.abc import AsyncGenerator, Mapping
from typing import TypeVar, cast

from redis.typing import EncodableT, FieldT

from .._internal._store._base import Id, WireValue
from .._internal._store._hash_expiry import HashFieldExpiry
from .._internal._store._records import Fields, T

F = TypeVar("F", bound=FieldT)


class Hash(HashFieldExpiry[T]):
    """Read or merge a flat record using native hash fields."""

    async def get(self, id: Id, /) -> T | None:
        key = self.key(id)
        fields = await self._db.hgetall(key)
        if not fields:
            return None
        typed_fields = cast(Fields, fields)
        return self._decode(typed_fields)

    async def write(self, id: Id, record: T, /) -> int:
        key = self.key(id)
        stored_fields = self._write_fields(record)
        return await self._db.hset(key, stored_fields)

    async def patch(self, id: Id, /, **fields: object) -> int:
        changes = self._patch(fields)
        return await self.write_fields(id, changes)

    async def write_fields(self, id: Id, fields: Mapping[F, EncodableT], /) -> int:
        """Write native scalar fields without applying the model codec."""
        if not fields:
            raise ValueError("A write requires at least one stored field.")
        key = self.key(id)
        return await self._db.hset(key, fields)

    async def read_fields(
        self, id: Id, /, *fields: WireValue
    ) -> list[WireValue | None]:
        if not fields:
            return []
        key = self.key(id)
        reply = await self._db.hmget(key, fields)
        return cast(list[WireValue | None], reply)

    async def get_field(self, id: Id, field: WireValue, /) -> WireValue | None:
        key = self.key(id)
        return await self._db.hget(key, field)

    async def has_field(self, id: Id, field: WireValue, /) -> bool:
        key = self.key(id)
        return await self._db.hexists(key, field)

    async def unset(self, id: Id, /, *fields: WireValue) -> int:
        if not fields:
            return 0
        key = self.key(id)
        return await self._db.hdel(key, *fields)

    async def set_if_absent(self, id: Id, field: str, value: object, /) -> bool:
        key = self.key(id)
        encoded_field = self._field(field, value)
        reply = await self._run("HSETNX", key, field, encoded_field)
        return bool(reply)

    async def incr(self, id: Id, field: str, amount: int = 1, /) -> int:
        self._number_field(field, int)
        key = self.key(id)
        return await self._db.hincrby(key, field, amount)

    async def incr_float(self, id: Id, field: str, amount: float = 1, /) -> float:
        self._number_field(field, float)
        key = self.key(id)
        result = await self._run("HINCRBYFLOAT", key, field, amount)
        typed_result = cast(float | WireValue, result)
        return float(typed_result)

    async def scan(
        self,
        id: Id,
        cursor: int = 0,
        /,
        *,
        match: WireValue | None = None,
        count: int | None = None,
    ) -> tuple[int, Fields]:
        key = self.key(id)
        reply = await self._db.hscan(key, cursor, match=match, count=count)
        return cast(tuple[int, Fields], reply)

    async def items(
        self, id: Id, /, *, match: WireValue | None = None, count: int | None = None
    ) -> AsyncGenerator[tuple[WireValue, WireValue], None]:
        cursor = 0
        while True:
            cursor, fields = await self.scan(id, cursor, match=match, count=count)
            for item in fields.items():
                yield item
            if not cursor:
                return
