from collections.abc import Mapping, Sequence

from redis.typing import EncodableT

from .._internal._client import ClusterClient
from .._internal._client._keys import GetExpiryOptions, SetOptions
from .._internal._store._base import TTL, Id, KeyId, WireValue, milliseconds
from .._internal._store._values import T, Values


class String(Values[T]):
    """Native strings or opaque values encoded by a caller-supplied codec."""

    async def get(self, id: Id, /) -> T | None:
        return self._value(await self._db.get(self.key(id)))

    async def write(
        self,
        id: Id,
        value: T,
        /,
        *,
        ttl: TTL | None = None,
        keep_ttl: bool = False,
        nx: bool = False,
        xx: bool = False,
    ) -> bool:
        options: SetOptions = {"keepttl": keep_ttl, "nx": nx, "xx": xx}
        if ttl is not None:
            options["px"] = ttl
        return (
            await self._db.set(self.key(id), self._encode(value), **options)
        ) is True

    async def compare_and_write(
        self,
        id: Id,
        expected: T,
        value: T,
        /,
        *,
        ttl: TTL | None = None,
        keep_ttl: bool = False,
    ) -> bool:
        """Compare native encoded bytes in one SET IFEQ."""
        options: list[EncodableT] = []
        if ttl is not None:
            options.extend(("PX", milliseconds(ttl)))
        if keep_ttl:
            options.append("KEEPTTL")
        return bool(
            await self._run(
                "SET",
                self.key(id),
                self._encode(value),
                "IFEQ",
                self._encode(expected),
                *options,
            )
        )

    async def get_delete(self, id: Id, /) -> T | None:
        return self._value(await self._db.getdel(self.key(id)))

    async def get_expire(
        self, id: Id, /, *, ttl: TTL | None = None, persist: bool = False
    ) -> T | None:
        options: GetExpiryOptions = {"persist": persist}
        if ttl is not None:
            options["px"] = ttl
        return self._value(await self._db.getex(self.key(id), **options))

    async def get_many(self, ids: Sequence[Id], /) -> list[T | None]:
        if not ids:
            return []
        return [
            self._value(value)
            for value in await self._db.mget([self.key(id) for id in ids])
        ]

    async def write_many(self, values: Mapping[KeyId, T], /) -> bool:
        return not values or await self._db.mset(
            {self.key(id): self._encode(value) for id, value in values.items()}
        )

    async def get_many_nonatomic(self, ids: Sequence[Id], /) -> list[T | None]:
        if not ids or not isinstance(self._db, ClusterClient):
            return await self.get_many(ids)
        return [
            self._value(value)
            for value in await self._db.mget_nonatomic([self.key(id) for id in ids])
        ]

    async def write_many_nonatomic(self, values: Mapping[KeyId, T], /) -> bool:
        if not values or not isinstance(self._db, ClusterClient):
            return await self.write_many(values)
        return all(
            await self._db.mset_nonatomic(
                {self.key(id): self._encode(value) for id, value in values.items()}
            )
        )

    async def incr(self, id: Id, amount: int = 1, /) -> int:
        self._require_raw()
        return await self._db.incrby(self.key(id), amount)

    async def incr_float(self, id: Id, amount: float = 1, /) -> float:
        self._require_raw()
        return await self._db.incrbyfloat(self.key(id), amount)

    async def range(self, id: Id, start: int, end: int, /) -> WireValue:
        self._require_raw()
        return await self._db.getrange(self.key(id), start, end)

    async def append(self, id: Id, value: T, /) -> int:
        self._require_raw()
        return await self._int("APPEND", self.key(id), self._encode(value))

    async def length(self, id: Id, /) -> int:
        self._require_raw()
        return await self._int("STRLEN", self.key(id))
