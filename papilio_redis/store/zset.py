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
        return await self._int("ZADD", self.key(id), *args)

    async def incr(self, id: Id, member: T, amount: float = 1, /) -> float:
        return float(
            cast(
                Score,
                await self._run("ZINCRBY", self.key(id), amount, self._encode(member)),
            )
        )

    async def score(self, id: Id, member: T, /) -> float | None:
        return await self._db.zscore(self.key(id), self._encode(member))

    async def scores(self, id: Id, /, *members: T) -> list[float | None]:
        if not members:
            return []
        result = cast(
            list[Score | None],
            await self._run(
                "ZMSCORE", self.key(id), *(self._encode(m) for m in members)
            ),
        )
        return [None if score is None else float(score) for score in result]

    async def rank(self, id: Id, member: T, /, *, reverse: bool = False) -> int | None:
        return cast(
            int | None,
            await self._run(
                "ZREVRANK" if reverse else "ZRANK", self.key(id), self._encode(member)
            ),
        )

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
        return self._values(
            await self._db.zrange(
                self.key(id),
                start,
                end,
                desc=reverse,
                byscore=by == "score",
                bylex=by == "lex",
                offset=offset,
                num=num,
            )
        )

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
        return self._scored(
            await self._db.zrange_with_scores(
                self.key(id),
                start,
                end,
                desc=reverse,
                byscore=by_score,
                offset=offset,
                num=num,
            )
        )

    async def pop_min(self, id: Id, count: int = 1, /) -> list[Scored[T]]:
        return self._scored(await self._run("ZPOPMIN", self.key(id), count))

    async def pop_max(self, id: Id, count: int = 1, /) -> list[Scored[T]]:
        return self._scored(await self._run("ZPOPMAX", self.key(id), count))

    async def remove(self, id: Id, /, *members: T) -> int:
        return (
            await self._db.zrem(self.key(id), *(self._encode(m) for m in members))
            if members
            else 0
        )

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
        return await self._int(command, self.key(id), start, end)

    async def count(self, id: Id, /) -> int:
        return await self._db.zcard(self.key(id))

    async def count_range(
        self,
        id: Id,
        start: EncodableT,
        end: EncodableT,
        /,
        *,
        by: Literal["score", "lex"] = "score",
    ) -> int:
        return await self._int(
            "ZCOUNT" if by == "score" else "ZLEXCOUNT", self.key(id), start, end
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
        cursor, rows = cast(
            tuple[int, object], await self._run("ZSCAN", self.key(id), cursor, *args)
        )
        return cursor, self._scored(rows)
