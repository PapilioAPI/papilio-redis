from collections.abc import Iterator, Mapping
from typing import cast

from ._base import WireValue


def wire_map(response: object, /) -> Mapping[WireValue, object]:
    """Accept an RESP3 map or the RESP2 alternating field/value array."""
    if isinstance(response, dict):
        return cast(dict[WireValue, object], response)
    typed_response = cast(list[object], response)
    tokens = iter(typed_response)
    keys = cast(Iterator[WireValue], tokens)
    pairs = zip(keys, tokens, strict=True)
    return dict(pairs)


def text(value: WireValue, /) -> str:
    return value.decode("utf-8") if isinstance(value, bytes) else value


def info(response: object, /) -> dict[str, int | float]:
    result: dict[str, int | float] = {}
    for key, value in wire_map(response).items():
        name = text(key)
        if isinstance(value, (int, float)):
            result[name] = value
        else:
            raw = cast(WireValue, value)
            result[name] = float(raw)
    return result
