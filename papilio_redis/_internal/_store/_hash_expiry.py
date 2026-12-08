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
        return (
            cast(
                list[int],
                await self._run(
                    "HPEXPIRE",
                    self.key(id),
                    milliseconds(ttl),
                    *args,
                    "FIELDS",
                    len(fields),
                    *fields,
                ),
            )
            if fields
            else []
        )

    async def field_ttls(self, id: Id, /, *fields: WireValue) -> list[int]:
        return (
            cast(
                list[int],
                await self._run("HPTTL", self.key(id), "FIELDS", len(fields), *fields),
            )
            if fields
            else []
        )

    async def persist_fields(self, id: Id, /, *fields: WireValue) -> list[int]:
        return (
            cast(
                list[int],
                await self._run(
                    "HPERSIST", self.key(id), "FIELDS", len(fields), *fields
                ),
            )
            if fields
            else []
        )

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
        return bool(
            await self._run(
                "HSETEX",
                self.key(id),
                *args,
                "PX",
                milliseconds(ttl),
                "FIELDS",
                len(data),
                *(token for item in data.items() for token in item),
            )
        )
