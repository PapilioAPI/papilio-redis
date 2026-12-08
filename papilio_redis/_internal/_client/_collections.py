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
        return cast(Value | None, await receive(self.native.hget(key, field)))

    async def hmget(self, key: KeyT, fields: Sequence[KeyT], /) -> list[Value | None]:
        return cast(list[Value | None], await receive(self.native.hmget(key, fields)))

    async def hgetall(self, key: KeyT, /) -> dict[Value, Value]:
        return cast(dict[Value, Value], await receive(self.native.hgetall(key)))

    async def hset(self, key: KeyT, values: Mapping[Field, EncodableT], /) -> int:
        return await receive(
            self.native.hset(key, mapping=cast(Mapping[FieldT, EncodableT], values))
        )

    async def hdel(self, key: KeyT, /, *fields: KeyT) -> int:
        return await receive(self.native.hdel(key, *fields))

    async def hexists(self, key: KeyT, field: KeyT, /) -> bool:
        return await receive(self.native.hexists(key, field))

    async def hincrby(self, key: KeyT, field: KeyT, amount: int = 1, /) -> int:
        return await receive(self.native.hincrby(key, field, amount))

    async def hscan(
        self,
        key: KeyT,
        cursor: int = 0,
        /,
        *,
        match: str | bytes | None = None,
        count: int | None = None,
    ) -> tuple[int, dict[Value, Value]]:
        return cast(
            tuple[int, dict[Value, Value]],
            await receive(self.native.hscan(key, cursor, match=match, count=count)),
        )

    async def lpush(self, key: KeyT, /, *values: EncodableT) -> int:
        return await receive(self.native.lpush(key, *values))

    async def rpush(self, key: KeyT, /, *values: EncodableT) -> int:
        return await receive(self.native.rpush(key, *values))

    async def lrange(self, key: KeyT, start: int, end: int, /) -> list[Value]:
        return cast(list[Value], await receive(self.native.lrange(key, start, end)))

    async def lindex(self, key: KeyT, index: int, /) -> Value | None:
        return cast(Value | None, await receive(self.native.lindex(key, index)))

    async def llen(self, key: KeyT, /) -> int:
        return await receive(self.native.llen(key))

    async def ltrim(self, key: KeyT, start: int, end: int, /) -> bool:
        return await receive(self.native.ltrim(key, start, end))

    async def lpop(self, key: KeyT, /) -> Value | None:
        return cast(Value | None, await receive(self.native.lpop(key)))

    async def rpop(self, key: KeyT, /) -> Value | None:
        return cast(Value | None, await receive(self.native.rpop(key)))

    async def sadd(self, key: KeyT, /, *values: EncodableT) -> int:
        return await receive(self.native.sadd(key, *values))

    async def srem(self, key: KeyT, /, *values: EncodableT) -> int:
        return await receive(self.native.srem(key, *values))

    async def sismember(self, key: KeyT, value: EncodableT, /) -> bool:
        return bool(await receive(self._execute("SISMEMBER", key, value)))

    async def smembers(self, key: KeyT, /) -> set[Value]:
        return cast(set[Value], await receive(self.native.smembers(key)))

    async def scard(self, key: KeyT, /) -> int:
        return await receive(self.native.scard(key))

    async def sunion(self, *keys: KeyT) -> set[Value]:
        return cast(set[Value], await receive(self._execute("SUNION", *keys)))

    async def sinter(self, *keys: KeyT) -> set[Value]:
        return cast(set[Value], await receive(self._execute("SINTER", *keys)))

    async def sdiff(self, *keys: KeyT) -> set[Value]:
        return cast(set[Value], await receive(self._execute("SDIFF", *keys)))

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
        result = await receive(
            self.native.zadd(key, scores, nx=nx, xx=xx, ch=ch, gt=gt, lt=lt)
        )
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
        result = await receive(
            cast(_SortedRange, self.native).zrange(
                key,
                start,
                end,
                desc=desc,
                byscore=byscore,
                bylex=bylex,
                offset=offset,
                num=num,
            )
        )
        return cast(list[Value], result)

    async def zscore(self, key: KeyT, member: EncodableT, /) -> float | None:
        return await receive(self.native.zscore(key, member))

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
        result = await receive(
            cast(_SortedRange, self.native).zrange(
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
        )
        pairs = cast(list[Sequence[Value | float]], result)
        return [(cast(Value, member), cast(float, score)) for member, score in pairs]

    async def zrem(self, key: KeyT, /, *members: EncodableT) -> int:
        return await receive(self.native.zrem(key, *members))

    async def zcard(self, key: KeyT, /) -> int:
        return await receive(self.native.zcard(key))
