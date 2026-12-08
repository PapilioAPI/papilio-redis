from typing import Generic, Protocol, TypeVar

from .._internal._store._adapter import json_adapter

T = TypeVar("T")


class Codec(Protocol[T]):
    def encode(self, value: T, /) -> bytes: ...

    def decode(self, value: bytes, /) -> T: ...


class JsonCodec(Generic[T]):
    """Encode an opaque snapshot using one prepared Pydantic adapter."""

    def __init__(self, model: type[T], /) -> None:
        self._adapter = json_adapter(model)

    def encode(self, value: T, /) -> bytes:
        return self._adapter.dump_json(value, round_trip=True)

    def decode(self, value: bytes, /) -> T:
        return self._adapter.validate_json(value)
