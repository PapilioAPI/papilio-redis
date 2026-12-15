from typing import NamedTuple, cast

from ._base import WireValue

Number = WireValue | int | float


class Sample(NamedTuple):
    timestamp_ms: int
    value: float


class Series(NamedTuple):
    key: WireValue
    labels: dict[WireValue, WireValue | None]
    samples: list[Sample]


def sample(raw: object, /) -> Sample:
    stamp, value = cast(tuple[int, Number], raw)
    number = float(value)
    return Sample(stamp, number)


def samples(raw: object, /) -> list[Sample]:
    return [sample(row) for row in cast(list[object], raw)]


def series(raw: object, /, *, latest_only: bool) -> list[Series]:
    if isinstance(raw, dict):
        return [
            _series(key, data[0], data[-1], latest_only)
            for key, data in cast(dict[WireValue, list[object]], raw).items()
        ]
    return [
        _series(key, labels, data, latest_only)
        for key, labels, data in cast(list[tuple[WireValue, object, object]], raw)
    ]


def _series(key: WireValue, labels: object, data: object, latest_only: bool) -> Series:
    pairs = cast(
        dict[WireValue, WireValue | None] | list[tuple[WireValue, WireValue | None]],
        labels,
    )
    values = ([sample(data)] if data else []) if latest_only else samples(data)
    mapping = dict(pairs)
    return Series(key, mapping, values)
