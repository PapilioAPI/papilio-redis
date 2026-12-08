from collections.abc import Iterator
from json import loads
from typing import NamedTuple, cast

from ._base import WireValue


class VectorHit(NamedTuple):
    member: WireValue
    score: float
    attributes: dict[str, object] | None = None


def attributes(raw: object, /) -> dict[str, object] | None:
    return (
        cast(dict[str, object], loads(cast(WireValue, raw)))
        if raw is not None
        else None
    )


def matches(raw: object, /, *, with_attributes: bool) -> list[VectorHit]:
    if isinstance(raw, dict):
        if with_attributes:
            return [
                VectorHit(member, float(score), attributes(value))
                for member, (score, value) in cast(
                    dict[WireValue, tuple[float, object]], raw
                ).items()
            ]
        return [
            VectorHit(member, float(score))
            for member, score in cast(dict[WireValue, float], raw).items()
        ]
    values = iter(cast(list[object], raw))
    members = cast(Iterator[WireValue], values)
    scores = cast(Iterator[float | WireValue], values)
    if with_attributes:
        return [
            VectorHit(member, float(score), attributes(value))
            for member, score, value in zip(members, scores, values, strict=True)
        ]
    return [
        VectorHit(member, float(score))
        for member, score in zip(members, scores, strict=True)
    ]
