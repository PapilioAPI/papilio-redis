from collections.abc import Mapping, Sequence
from typing import Literal, NamedTuple

from redis.typing import EncodableT

Duplicate = Literal["BLOCK", "FIRST", "LAST", "MIN", "MAX", "SUM"]
Aggregator = Literal[
    "AVG",
    "SUM",
    "MIN",
    "MAX",
    "RANGE",
    "COUNT",
    "FIRST",
    "LAST",
    "STD.P",
    "STD.S",
    "VAR.P",
    "VAR.S",
    "TWA",
]


class Aggregation(NamedTuple):
    function: Aggregator
    bucket_ms: int
    align: int | Literal["-", "+"] | None = None
    timestamp: Literal["-", "+", "~"] | None = None
    empty: bool = False


def configuration(
    retention_ms: int | None,
    duplicate: Duplicate | None,
    labels: Mapping[str, str] | None,
    chunk_size: int | None,
) -> list[EncodableT]:
    args: list[EncodableT] = []
    for option, value in (
        ("RETENTION", retention_ms),
        ("CHUNK_SIZE", chunk_size),
        ("DUPLICATE_POLICY", duplicate),
    ):
        if value is not None:
            args.extend((option, value))
    if labels is not None:
        args.append("LABELS")
        args.extend(token for item in labels.items() for token in item)
    return args


def label_options(with_labels: bool, selected: Sequence[str]) -> list[str]:
    if with_labels and selected:
        raise ValueError("Choose with_labels or selected_labels.")
    return (
        ["WITHLABELS"]
        if with_labels
        else ["SELECTED_LABELS", *selected]
        if selected
        else []
    )


def range_options(
    count: int | None,
    latest: bool,
    values: tuple[float, float] | None,
    timestamps: Sequence[int],
    aggregate: Aggregation | None,
    labels: Sequence[str] = (),
) -> list[EncodableT]:
    args: list[EncodableT] = ["LATEST"] if latest else []
    if timestamps:
        args.extend(("FILTER_BY_TS", *timestamps))
    if values is not None:
        args.extend(("FILTER_BY_VALUE", *values))
    args.extend(labels)
    if count is not None:
        args.extend(("COUNT", count))
    if aggregate is not None:
        if aggregate.align is not None:
            args.extend(("ALIGN", aggregate.align))
        args.extend(("AGGREGATION", aggregate.function, aggregate.bucket_ms))
        if aggregate.timestamp is not None:
            args.extend(("BUCKETTIMESTAMP", aggregate.timestamp))
        if aggregate.empty:
            args.append("EMPTY")
    return args
