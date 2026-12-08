from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta
from typing import Literal, TypedDict, TypeVar, Unpack, cast, overload

from redis.typing import EncodableT, KeyT

from .._errors._response import receive
from ._wire import Native, Value, Wire

Key = TypeVar("Key", str, bytes, memoryview)


class _ExpiryOptions(TypedDict, total=False):
    ex: int | timedelta | str
    px: int | timedelta | str
    exat: int | datetime
    pxat: int | datetime


class _SetOptions(_ExpiryOptions, total=False):
    nx: bool
    xx: bool
    keepttl: bool
    ifeq: str | bytes
    ifne: str | bytes
    ifdeq: str
    ifdne: str


class _GetExpiryOptions(_ExpiryOptions, total=False):
    persist: bool


class KeyCommands(Wire[Value, Native]):
    async def exists(self, *keys: KeyT) -> int:
        return await receive(self.native.exists(*keys))

    async def delete(self, *keys: KeyT) -> int:
        return await receive(self.native.delete(*keys))

    async def unlink(self, *keys: KeyT) -> int:
        return await receive(self.native.unlink(*keys))

    async def type(self, key: KeyT, /) -> Value:
        return cast(Value, await receive(self.native.type(key)))

    async def pttl(self, key: KeyT, /) -> int:
        return await receive(self.native.pttl(key))

    async def ttl(self, key: KeyT, /) -> int:
        return await receive(self.native.ttl(key))

    async def pexpire(self, key: KeyT, milliseconds: int | timedelta, /) -> bool:
        return await receive(self.native.pexpire(key, milliseconds))

    async def persist(self, key: KeyT, /) -> bool:
        return await receive(self.native.persist(key))

    async def get(self, key: KeyT, /) -> Value | None:
        return cast(Value | None, await receive(self.native.get(key)))

    async def mget(self, keys: Sequence[KeyT], /) -> list[Value | None]:
        return cast(list[Value | None], await receive(self.native.mget(keys)))

    async def mset(self, values: Mapping[Key, EncodableT], /) -> bool:
        return await receive(self.native.mset(values))

    async def getdel(self, key: KeyT, /) -> Value | None:
        return cast(Value | None, await receive(self.native.getdel(key)))

    async def getex(
        self, key: KeyT, /, **options: Unpack[_GetExpiryOptions]
    ) -> Value | None:
        return cast(Value | None, await receive(self.native.getex(key, **options)))

    async def incrby(self, key: KeyT, amount: int = 1, /) -> int:
        return await receive(self.native.incrby(key, amount))

    async def incrbyfloat(self, key: KeyT, amount: float = 1, /) -> float:
        return await receive(self.native.incrbyfloat(key, amount))

    async def getrange(self, key: KeyT, start: int, end: int, /) -> Value:
        return cast(Value, await receive(self.native.getrange(key, start, end)))

    @overload
    async def set(
        self,
        key: KeyT,
        value: EncodableT,
        /,
        *,
        get: Literal[True],
        **options: Unpack[_SetOptions],
    ) -> Value | None: ...

    @overload
    async def set(
        self,
        key: KeyT,
        value: EncodableT,
        /,
        *,
        get: Literal[False] = False,
        **options: Unpack[_SetOptions],
    ) -> Literal[True] | None: ...

    @overload
    async def set(
        self,
        key: KeyT,
        value: EncodableT,
        /,
        *,
        get: bool,
        **options: Unpack[_SetOptions],
    ) -> Value | Literal[True] | None: ...

    async def set(
        self,
        key: KeyT,
        value: EncodableT,
        /,
        *,
        get: bool = False,
        **options: Unpack[_SetOptions],
    ) -> Value | Literal[True] | None:
        return cast(
            Value | Literal[True] | None,
            await receive(self.native.set(key, value, get=get, **options)),
        )
