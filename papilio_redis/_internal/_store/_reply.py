from collections.abc import Iterator, Mapping
from typing import cast

from ._base import WireValue


def wire_map(response: object, /) -> Mapping[WireValue, object]:
    """Accept an RESP3 map or the RESP2 alternating field/value array."""
    if isinstance(response, dict):
        return cast(dict[WireValue, object], response)
    tokens = iter(cast(list[object], response))
    return dict(zip(cast(Iterator[WireValue], tokens), tokens, strict=True))


def text(value: WireValue, /) -> str:
    return value.decode("utf-8") if isinstance(value, bytes) else value


def info(response: object, /) -> dict[str, int | float]:
    return {
        text(key): value
        if isinstance(value, (int, float))
        else float(cast(WireValue, value))
        for key, value in wire_map(response).items()
    }
