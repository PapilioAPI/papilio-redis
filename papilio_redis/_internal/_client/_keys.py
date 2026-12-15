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


class SetOptions(_ExpiryOptions, total=False):
    nx: bool
    xx: bool
    keepttl: bool
    ifeq: str | bytes
    ifne: str | bytes
    ifdeq: str
    ifdne: str


class GetExpiryOptions(_ExpiryOptions, total=False):
    persist: bool


class KeyCommands(Wire[Value, Native]):
    async def exists(self, *keys: KeyT) -> int:
        command = self.native.exists(*keys)
        return await receive(command)

    async def delete(self, *keys: KeyT) -> int:
        command = self.native.delete(*keys)
        return await receive(command)

    async def unlink(self, *keys: KeyT) -> int:
        command = self.native.unlink(*keys)
        return await receive(command)

    async def type(self, key: KeyT, /) -> Value:
        command = self.native.type(key)
        reply = await receive(command)
        return cast(Value, reply)

    async def pttl(self, key: KeyT, /) -> int:
        command = self.native.pttl(key)
        return await receive(command)

    async def ttl(self, key: KeyT, /) -> int:
        command = self.native.ttl(key)
        return await receive(command)

    async def pexpire(self, key: KeyT, milliseconds: int | timedelta, /) -> bool:
        command = self.native.pexpire(key, milliseconds)
        return await receive(command)

    async def persist(self, key: KeyT, /) -> bool:
        command = self.native.persist(key)
        return await receive(command)

    async def get(self, key: KeyT, /) -> Value | None:
        command = self.native.get(key)
        reply = await receive(command)
        return cast(Value | None, reply)

    async def mget(self, keys: Sequence[KeyT], /) -> list[Value | None]:
        command = self.native.mget(keys)
        reply = await receive(command)
        return cast(list[Value | None], reply)

    async def mset(self, values: Mapping[Key, EncodableT], /) -> bool:
        command = self.native.mset(values)
        return await receive(command)

    async def getdel(self, key: KeyT, /) -> Value | None:
        command = self.native.getdel(key)
        reply = await receive(command)
        return cast(Value | None, reply)

    async def getex(
        self, key: KeyT, /, **options: Unpack[GetExpiryOptions]
    ) -> Value | None:
        command = self.native.getex(key, **options)
        reply = await receive(command)
        return cast(Value | None, reply)

    async def incrby(self, key: KeyT, amount: int = 1, /) -> int:
        command = self.native.incrby(key, amount)
        return await receive(command)

    async def incrbyfloat(self, key: KeyT, amount: float = 1, /) -> float:
        command = self.native.incrbyfloat(key, amount)
        return await receive(command)

    async def getrange(self, key: KeyT, start: int, end: int, /) -> Value:
        command = self.native.getrange(key, start, end)
        reply = await receive(command)
        return cast(Value, reply)

    @overload
    async def set(
        self,
        key: KeyT,
        value: EncodableT,
        /,
        *,
        get: Literal[True],
        **options: Unpack[SetOptions],
    ) -> Value | None: ...

    @overload
    async def set(
        self,
        key: KeyT,
        value: EncodableT,
        /,
        *,
        get: Literal[False] = False,
        **options: Unpack[SetOptions],
    ) -> Literal[True] | None: ...

    @overload
    async def set(
        self,
        key: KeyT,
        value: EncodableT,
        /,
        *,
        get: bool,
        **options: Unpack[SetOptions],
    ) -> Value | Literal[True] | None: ...

    async def set(
        self,
        key: KeyT,
        value: EncodableT,
        /,
        *,
        get: bool = False,
        **options: Unpack[SetOptions],
    ) -> Value | Literal[True] | None:
        command = self.native.set(key, value, get=get, **options)
        reply = await receive(command)
        return cast(Value | Literal[True] | None, reply)
