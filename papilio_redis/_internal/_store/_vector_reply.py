from collections.abc import Iterator
from json import loads
from typing import NamedTuple, cast

from ._base import WireValue


class VectorHit(NamedTuple):
    member: WireValue
    score: float
    attributes: dict[str, object] | None = None


def attributes(raw: object, /) -> dict[str, object] | None:
    if raw is None:
        return None
    typed_raw = cast(WireValue, raw)
    data = loads(typed_raw)
    return cast(dict[str, object], data)


def _hit(
    member: WireValue, score: float | WireValue, value: object = None
) -> VectorHit:
    similarity = float(score)
    metadata = attributes(value)
    return VectorHit(member, similarity, metadata)


def matches(raw: object, /, *, with_attributes: bool) -> list[VectorHit]:
    if isinstance(raw, dict):
        if with_attributes:
            return [
                _hit(member, score, value)
                for member, (score, value) in cast(
                    dict[WireValue, tuple[float, object]], raw
                ).items()
            ]
        return [
            _hit(member, score)
            for member, score in cast(dict[WireValue, float], raw).items()
        ]
    typed_raw = cast(list[object], raw)
    values = iter(typed_raw)
    members = cast(Iterator[WireValue], values)
    scores = cast(Iterator[float | WireValue], values)
    if with_attributes:
        return [
            _hit(member, score, value)
            for member, score, value in zip(members, scores, values, strict=True)
        ]
    return [_hit(member, score) for member, score in zip(members, scores, strict=True)]
