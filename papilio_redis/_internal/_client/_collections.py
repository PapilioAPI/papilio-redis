from collections.abc import Awaitable, Mapping, Sequence
from typing import Protocol, TypeVar, cast

from redis.typing import EncodableT, FieldT, KeyT

from .._errors._response import receive
from ._wire import Native, Value, Wire

Field = TypeVar("Field", bound=FieldT)
Member = TypeVar("Member", str, bytes, memoryview)


class _SortedRange(Protocol):
    def zrange(
        self,
        key: KeyT,
        start: EncodableT,
        end: EncodableT,
        /,
        *,
        desc: bool,
        byscore: bool,
        bylex: bool,
        offset: int | None,
        num: int | None,
        withscores: bool = False,
    ) -> Awaitable[object]: ...


class CollectionCommands(Wire[Value, Native]):
    async def hget(self, key: KeyT, field: KeyT, /) -> Value | None:
        command = self.native.hget(key, field)
        reply = await receive(command)
        return cast(Value | None, reply)

    async def hmget(self, key: KeyT, fields: Sequence[KeyT], /) -> list[Value | None]:
        command = self.native.hmget(key, fields)
        reply = await receive(command)
        return cast(list[Value | None], reply)

    async def hgetall(self, key: KeyT, /) -> dict[Value, Value]:
        command = self.native.hgetall(key)
        reply = await receive(command)
        return cast(dict[Value, Value], reply)

    async def hset(self, key: KeyT, values: Mapping[Field, EncodableT], /) -> int:
        typed_values = cast(Mapping[FieldT, EncodableT], values)
        command = self.native.hset(key, mapping=typed_values)
        return await receive(command)

    async def hdel(self, key: KeyT, /, *fields: KeyT) -> int:
        command = self.native.hdel(key, *fields)
        return await receive(command)

    async def hexists(self, key: KeyT, field: KeyT, /) -> bool:
        command = self.native.hexists(key, field)
        return await receive(command)

    async def hincrby(self, key: KeyT, field: KeyT, amount: int = 1, /) -> int:
        command = self.native.hincrby(key, field, amount)
        return await receive(command)

    async def hscan(
        self,
        key: KeyT,
        cursor: int = 0,
        /,
        *,
        match: str | bytes | None = None,
        count: int | None = None,
    ) -> tuple[int, dict[Value, Value]]:
        command = self.native.hscan(key, cursor, match=match, count=count)
        reply = await receive(command)
        return cast(tuple[int, dict[Value, Value]], reply)

    async def lpush(self, key: KeyT, /, *values: EncodableT) -> int:
        command = self.native.lpush(key, *values)
        return await receive(command)

    async def rpush(self, key: KeyT, /, *values: EncodableT) -> int:
        command = self.native.rpush(key, *values)
        return await receive(command)

    async def lrange(self, key: KeyT, start: int, end: int, /) -> list[Value]:
        command = self.native.lrange(key, start, end)
        reply = await receive(command)
        return cast(list[Value], reply)

    async def lindex(self, key: KeyT, index: int, /) -> Value | None:
        command = self.native.lindex(key, index)
        reply = await receive(command)
        return cast(Value | None, reply)

    async def llen(self, key: KeyT, /) -> int:
        command = self.native.llen(key)
        return await receive(command)

    async def ltrim(self, key: KeyT, start: int, end: int, /) -> bool:
        command = self.native.ltrim(key, start, end)
        return await receive(command)

    async def lpop(self, key: KeyT, /) -> Value | None:
        command = self.native.lpop(key)
        reply = await receive(command)
        return cast(Value | None, reply)

    async def rpop(self, key: KeyT, /) -> Value | None:
        command = self.native.rpop(key)
        reply = await receive(command)
        return cast(Value | None, reply)

    async def sadd(self, key: KeyT, /, *values: EncodableT) -> int:
        command = self.native.sadd(key, *values)
        return await receive(command)

    async def srem(self, key: KeyT, /, *values: EncodableT) -> int:
        command = self.native.srem(key, *values)
        return await receive(command)

    async def sismember(self, key: KeyT, value: EncodableT, /) -> bool:
        command = self._execute("SISMEMBER", key, value)
        reply = await receive(command)
        return bool(reply)

    async def smembers(self, key: KeyT, /) -> set[Value]:
        command = self.native.smembers(key)
        reply = await receive(command)
        return cast(set[Value], reply)

    async def scard(self, key: KeyT, /) -> int:
        command = self.native.scard(key)
        return await receive(command)

    async def sunion(self, *keys: KeyT) -> set[Value]:
        command = self._execute("SUNION", *keys)
        reply = await receive(command)
        return cast(set[Value], reply)

    async def sinter(self, *keys: KeyT) -> set[Value]:
        command = self._execute("SINTER", *keys)
        reply = await receive(command)
        return cast(set[Value], reply)

    async def sdiff(self, *keys: KeyT) -> set[Value]:
        command = self._execute("SDIFF", *keys)
        reply = await receive(command)
        return cast(set[Value], reply)

    async def zadd(
        self,
        key: KeyT,
        scores: Mapping[Member, float],
        /,
        *,
        nx: bool = False,
        xx: bool = False,
        ch: bool = False,
        gt: bool = False,
        lt: bool = False,
    ) -> int:
        command = self.native.zadd(key, scores, nx=nx, xx=xx, ch=ch, gt=gt, lt=lt)
        result = await receive(command)
        return cast(int, result)

    async def zrange(
        self,
        key: KeyT,
        start: EncodableT,
        end: EncodableT,
        /,
        *,
        desc: bool = False,
        byscore: bool = False,
        bylex: bool = False,
        offset: int | None = None,
        num: int | None = None,
    ) -> list[Value]:
        command = cast(_SortedRange, self.native).zrange(
            key,
            start,
            end,
            desc=desc,
            byscore=byscore,
            bylex=bylex,
            offset=offset,
            num=num,
        )
        result = await receive(command)
        return cast(list[Value], result)

    async def zscore(self, key: KeyT, member: EncodableT, /) -> float | None:
        command = self.native.zscore(key, member)
        return await receive(command)

    async def zrange_with_scores(
        self,
        key: KeyT,
        start: EncodableT,
        end: EncodableT,
        /,
        *,
        desc: bool = False,
        byscore: bool = False,
        offset: int | None = None,
        num: int | None = None,
    ) -> list[tuple[Value, float]]:
        command = cast(_SortedRange, self.native).zrange(
            key,
            start,
            end,
            desc=desc,
            byscore=byscore,
            bylex=False,
            offset=offset,
            num=num,
            withscores=True,
        )
        result = await receive(command)
        pairs = cast(list[Sequence[Value | float]], result)
        return [(cast(Value, member), cast(float, score)) for member, score in pairs]

    async def zrem(self, key: KeyT, /, *members: EncodableT) -> int:
        command = self.native.zrem(key, *members)
        return await receive(command)

    async def zcard(self, key: KeyT, /) -> int:
        command = self.native.zcard(key)
        return await receive(command)
