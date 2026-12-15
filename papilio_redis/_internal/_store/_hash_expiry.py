from typing import Literal, cast

from ._base import TTL, Id, WireValue, milliseconds
from ._records import Records, T


class HashFieldExpiry(Records[T]):
    """Per-field expiry, separate from the key's lifetime."""

    async def expire_fields(
        self,
        id: Id,
        ttl: TTL,
        /,
        *fields: WireValue,
        condition: Literal["NX", "XX", "GT", "LT"] | None = None,
    ) -> list[int]:
        args = (condition,) if condition else ()
        if not fields:
            return []
        key = self.key(id)
        duration_ms = milliseconds(ttl)
        size = len(fields)
        reply = await self._run(
            "HPEXPIRE", key, duration_ms, *args, "FIELDS", size, *fields
        )
        return cast(list[int], reply)

    async def field_ttls(self, id: Id, /, *fields: WireValue) -> list[int]:
        if not fields:
            return []
        key = self.key(id)
        size = len(fields)
        reply = await self._run("HPTTL", key, "FIELDS", size, *fields)
        return cast(list[int], reply)

    async def persist_fields(self, id: Id, /, *fields: WireValue) -> list[int]:
        if not fields:
            return []
        key = self.key(id)
        size = len(fields)
        reply = await self._run("HPERSIST", key, "FIELDS", size, *fields)
        return cast(list[int], reply)

    async def write_fields_with_expiry(
        self,
        id: Id,
        ttl: TTL,
        /,
        *,
        condition: Literal["FNX", "FXX"] | None = None,
        **fields: object,
    ) -> bool:
        data = self._patch(fields)
        if not data:
            raise ValueError("A write requires at least one stored field.")
        args = (condition,) if condition else ()
        key = self.key(id)
        duration_ms = milliseconds(ttl)
        size = len(data)
        reply = await self._run(
            "HSETEX",
            key,
            *args,
            "PX",
            duration_ms,
            "FIELDS",
            size,
            *(token for item in data.items() for token in item),
        )
        return bool(reply)
