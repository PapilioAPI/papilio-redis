from collections.abc import Iterable, Mapping, Sequence
from typing import Literal, cast

from .._internal._store._base import Id
from .._internal._store._series_options import (
    Aggregation,
    Aggregator,
    Duplicate,
    configuration,
    range_options,
)
from .._internal._store._series_query import TimeSeriesQueries
from .._internal._store._series_reply import Sample, sample, samples
from ..exceptions import ResponseError


class TimeSeries(TimeSeriesQueries):
    """Native Redis TimeSeries samples, labels, and compaction rules."""

    async def create(
        self,
        id: Id,
        /,
        *,
        retention_ms: int | None = None,
        duplicate: Duplicate | None = None,
        labels: Mapping[str, str] | None = None,
        encoding: Literal["COMPRESSED", "UNCOMPRESSED"] | None = None,
        chunk_size: int | None = None,
    ) -> bool:
        args = configuration(retention_ms, duplicate, labels, chunk_size)
        if encoding is not None:
            args.extend(("ENCODING", encoding))
        key = self.key(id)
        reply = await self._run("TS.CREATE", key, *args)
        return bool(reply)

    async def alter(
        self,
        id: Id,
        /,
        *,
        retention_ms: int | None = None,
        duplicate: Duplicate | None = None,
        labels: Mapping[str, str] | None = None,
        chunk_size: int | None = None,
    ) -> bool:
        key = self.key(id)
        reply = await self._run(
            "TS.ALTER", key, *configuration(retention_ms, duplicate, labels, chunk_size)
        )
        return bool(reply)

    async def add(
        self,
        id: Id,
        timestamp_ms: int | Literal["*"],
        value: float,
        /,
        *,
        on_duplicate: Duplicate | None = None,
    ) -> int:
        options = ("ON_DUPLICATE", on_duplicate) if on_duplicate else ()
        key = self.key(id)
        return await self._int("TS.ADD", key, timestamp_ms, value, *options)

    async def add_many(self, id: Id, /, *values: Sample) -> list[int | ResponseError]:
        return await self.add_to_many((id, item) for item in values)

    async def add_to_many(
        self,
        values: Iterable[tuple[Id, Sample]],
        /,
    ) -> list[int | ResponseError]:
        """Keep native per-sample errors in order with successful timestamps."""
        args = [token for id, item in values for token in (self.key(id), *item)]
        if not args:
            return []
        reply = await self._run("TS.MADD", *args)
        return cast(list[int | ResponseError], reply)

    async def get(self, id: Id, /, *, latest: bool = False) -> Sample | None:
        key = self.key(id)
        raw = await self._run("TS.GET", key, *(("LATEST",) if latest else ()))
        return sample(raw) if raw else None

    async def range(
        self,
        id: Id,
        start: int | Literal["-"] = "-",
        end: int | Literal["+"] = "+",
        /,
        *,
        reverse: bool = False,
        count: int | None = None,
        latest: bool = False,
        values: tuple[float, float] | None = None,
        timestamps: Sequence[int] = (),
        aggregate: Aggregation | None = None,
    ) -> list[Sample]:
        args = range_options(count, latest, values, timestamps, aggregate)
        key = self.key(id)
        reply = await self._run(
            "TS.REVRANGE" if reverse else "TS.RANGE", key, start, end, *args
        )
        return samples(reply)

    async def create_rule(
        self,
        source: Id,
        destination: Id,
        function: Aggregator,
        bucket_ms: int,
        /,
        *,
        align_ms: int | None = None,
    ) -> bool:
        args = (align_ms,) if align_ms is not None else ()
        source_key = self.key(source)
        destination_key = self.key(destination)
        reply = await self._run(
            "TS.CREATERULE",
            source_key,
            destination_key,
            "AGGREGATION",
            function,
            bucket_ms,
            *args,
        )
        return bool(reply)

    async def delete_rule(self, source: Id, destination: Id, /) -> bool:
        source_key = self.key(source)
        destination_key = self.key(destination)
        reply = await self._run("TS.DELETERULE", source_key, destination_key)
        return bool(reply)

    async def delete_range(self, id: Id, start_ms: int, end_ms: int, /) -> int:
        key = self.key(id)
        return await self._int("TS.DEL", key, start_ms, end_ms)
