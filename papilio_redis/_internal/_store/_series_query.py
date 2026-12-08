from collections.abc import Sequence
from typing import Literal, cast

from ._base import Bound, WireValue
from ._series_options import Aggregation, label_options, range_options
from ._series_reply import Series, series


class TimeSeriesQueries(Bound):
    """Server-wide TimeSeries label queries and aggregation."""

    async def query_latest(
        self,
        filter: str,
        /,
        *filters: str,
        with_labels: bool = False,
        selected_labels: Sequence[str] = (),
        latest: bool = False,
    ) -> list[Series]:
        args = ["LATEST"] if latest else []
        args.extend(label_options(with_labels, selected_labels))
        return series(
            await self._run("TS.MGET", *args, "FILTER", filter, *filters),
            latest_only=True,
        )

    async def query_range(
        self,
        filter: str,
        /,
        *filters: str,
        start: int | Literal["-"] = "-",
        end: int | Literal["+"] = "+",
        reverse: bool = False,
        count: int | None = None,
        latest: bool = False,
        values: tuple[float, float] | None = None,
        timestamps: Sequence[int] = (),
        aggregate: Aggregation | None = None,
        with_labels: bool = False,
        selected_labels: Sequence[str] = (),
        group_by: tuple[
            str,
            Literal[
                "AVG",
                "SUM",
                "MIN",
                "MAX",
                "RANGE",
                "COUNT",
                "STD.P",
                "STD.S",
                "VAR.P",
                "VAR.S",
            ],
        ]
        | None = None,
    ) -> list[Series]:
        args = range_options(
            count,
            latest,
            values,
            timestamps,
            aggregate,
            label_options(with_labels, selected_labels),
        )
        args.extend(("FILTER", filter, *filters))
        if group_by is not None:
            label, reduce = group_by
            args.extend(("GROUPBY", label, "REDUCE", reduce))
        return series(
            await self._run(
                "TS.MREVRANGE" if reverse else "TS.MRANGE", start, end, *args
            ),
            latest_only=False,
        )

    async def query_keys(self, filter: str, /, *filters: str) -> list[WireValue]:
        return cast(list[WireValue], await self._run("TS.QUERYINDEX", filter, *filters))
