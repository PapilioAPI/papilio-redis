from collections.abc import Mapping
from typing import Literal, cast

from redis.typing import EncodableT

from .._internal._store._base import Id, WireValue
from .._internal._store._values import T
from .._internal._store._zset_algebra import Score, Scored, SortedSetAlgebra

Order = Literal["rank", "score", "lex"]


class ZSet(SortedSetAlgebra[T]):
    """Native ordering and scores."""

    async def add(
        self,
        id: Id,
        scores: Mapping[T, float],
        /,
        *,
        nx: bool = False,
        xx: bool = False,
        changed: bool = False,
        gt: bool = False,
        lt: bool = False,
    ) -> int:
        if not scores:
            return 0
        args: list[EncodableT] = []
        for enabled, flag in (
            (nx, "NX"),
            (xx, "XX"),
            (gt, "GT"),
            (lt, "LT"),
            (changed, "CH"),
        ):
            if enabled:
                args.append(flag)
        args.extend(
            token
            for value, score in scores.items()
            for token in (score, self._encode(value))
        )
        key = self.key(id)
        return await self._int("ZADD", key, *args)

    async def incr(self, id: Id, member: T, amount: float = 1, /) -> float:
        key = self.key(id)
        encoded_member = self._encode(member)
        reply = await self._run("ZINCRBY", key, amount, encoded_member)
        typed_value = cast(Score, reply)
        return float(typed_value)

    async def score(self, id: Id, member: T, /) -> float | None:
        key = self.key(id)
        encoded_member = self._encode(member)
        return await self._db.zscore(key, encoded_member)

    async def scores(self, id: Id, /, *members: T) -> list[float | None]:
        if not members:
            return []
        key = self.key(id)
        reply = await self._run("ZMSCORE", key, *(self._encode(m) for m in members))
        result = cast(list[Score | None], reply)
        return [None if score is None else float(score) for score in result]

    async def rank(self, id: Id, member: T, /, *, reverse: bool = False) -> int | None:
        key = self.key(id)
        encoded_member = self._encode(member)
        reply = await self._run("ZREVRANK" if reverse else "ZRANK", key, encoded_member)
        return cast(int | None, reply)

    async def range(
        self,
        id: Id,
        start: EncodableT = 0,
        end: EncodableT = -1,
        /,
        *,
        by: Order = "rank",
        reverse: bool = False,
        limit: tuple[int, int] | None = None,
    ) -> list[T]:
        offset, num = limit or (None, None)
        key = self.key(id)
        reply = await self._db.zrange(
            key,
            start,
            end,
            desc=reverse,
            byscore=by == "score",
            bylex=by == "lex",
            offset=offset,
            num=num,
        )
        return self._values(reply)

    async def range_with_scores(
        self,
        id: Id,
        start: EncodableT = 0,
        end: EncodableT = -1,
        /,
        *,
        by_score: bool = False,
        reverse: bool = False,
        limit: tuple[int, int] | None = None,
    ) -> list[Scored[T]]:
        offset, num = limit or (None, None)
        key = self.key(id)
        reply = await self._db.zrange_with_scores(
            key, start, end, desc=reverse, byscore=by_score, offset=offset, num=num
        )
        return self._scored(reply)

    async def pop_min(self, id: Id, count: int = 1, /) -> list[Scored[T]]:
        key = self.key(id)
        reply = await self._run("ZPOPMIN", key, count)
        return self._scored(reply)

    async def pop_max(self, id: Id, count: int = 1, /) -> list[Scored[T]]:
        key = self.key(id)
        reply = await self._run("ZPOPMAX", key, count)
        return self._scored(reply)

    async def remove(self, id: Id, /, *members: T) -> int:
        if not members:
            return 0
        key = self.key(id)
        return await self._db.zrem(key, *(self._encode(m) for m in members))

    async def remove_range(
        self,
        id: Id,
        start: EncodableT,
        end: EncodableT,
        /,
        *,
        by: Order = "rank",
    ) -> int:
        command = {
            "rank": "ZREMRANGEBYRANK",
            "score": "ZREMRANGEBYSCORE",
            "lex": "ZREMRANGEBYLEX",
        }[by]
        key = self.key(id)
        return await self._int(command, key, start, end)

    async def count(self, id: Id, /) -> int:
        key = self.key(id)
        return await self._db.zcard(key)

    async def count_range(
        self,
        id: Id,
        start: EncodableT,
        end: EncodableT,
        /,
        *,
        by: Literal["score", "lex"] = "score",
    ) -> int:
        key = self.key(id)
        return await self._int(
            "ZCOUNT" if by == "score" else "ZLEXCOUNT", key, start, end
        )

    async def scan(
        self,
        id: Id,
        cursor: int = 0,
        /,
        *,
        match: WireValue | None = None,
        count: int | None = None,
    ) -> tuple[int, list[Scored[T]]]:
        args: list[EncodableT] = []
        if match is not None:
            args.extend(("MATCH", match))
        if count is not None:
            args.extend(("COUNT", count))
        key = self.key(id)
        reply = await self._run("ZSCAN", key, cursor, *args)
        cursor, rows = cast(tuple[int, object], reply)
        return cursor, self._scored(rows)
