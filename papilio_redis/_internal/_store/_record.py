from collections.abc import Callable, Mapping
from dataclasses import MISSING, InitVar, fields, is_dataclass
from math import isfinite
from operator import attrgetter
from types import UnionType
from typing import (
    Generic,
    NamedTuple,
    Union,
    cast,
    get_args,
    get_origin,
    get_type_hints,
)

from redis.typing import EncodableT, FieldT

from ...store.model import M
from ._base import StoreClient, WireValue


class _Field(NamedTuple):
    name: str
    key: WireValue
    read: Callable[[object], object]
    encode: Callable[[object], EncodableT]
    decode: Callable[[WireValue], object]
    kind: type[object]
    required: bool
    nullable: bool


def _boolean(value: WireValue, /) -> bool:
    if value in (b"1", "1"):
        return True
    if value in (b"0", "0"):
        return False
    raise ValueError("Expected a stored boolean encoded as 0 or 1.")


def _number(value: WireValue, /) -> float:
    number = float(value)
    if not isfinite(number):
        raise ValueError("Expected a finite stored number.")
    return number


def _encoder(kind: type[object], name: str) -> Callable[[object], EncodableT]:
    def encode(value: object, /) -> EncodableT:
        if type(value) is not kind:
            raise ValueError(f"Expected {kind.__name__} for field {name!r}.")
        if kind is bool:
            return int(cast(bool, value))
        if kind is float and not isfinite(cast(float, value)):
            raise ValueError(f"Expected a finite number for field {name!r}.")
        return cast(EncodableT, value)

    return encode


class Record(Generic[M]):
    def __init__(self, db: StoreClient, model: type[M], /) -> None:
        if not is_dataclass(model):
            raise TypeError("Use @store.model or @dataclass on a store.Model subclass.")
        annotations = get_type_hints(model)
        if any(isinstance(hint, InitVar) for hint in annotations.values()):
            raise TypeError("Redis model records do not support InitVar fields.")
        client_encoder = db.native.get_encoder()
        encoding = cast(str, client_encoder.encoding)
        errors = cast(str, client_encoder.encoding_errors)
        text = db.decode_responses

        def decode_text(value: WireValue, /) -> str:
            return value.decode(encoding, errors) if isinstance(value, bytes) else value

        decoders: dict[object, Callable[[WireValue], object]] = {
            str: decode_text,
            int: int,
            float: _number,
            bool: _boolean,
        }
        if not text:
            decoders[bytes] = lambda value: value
        compiled: list[_Field] = []
        for field in fields(model):
            if not field.init:
                continue
            hint: object = annotations[field.name]
            args = get_args(hint) if get_origin(hint) in (Union, UnionType) else ()
            nullable = len(args) == 2 and type(None) in args
            kind: object = (
                next(arg for arg in args if arg is not type(None)) if nullable else hint
            )
            decode = decoders.get(kind)
            if decode is None:
                raise TypeError(
                    f"Unsupported Redis hash field {field.name!r} ({hint!r})."
                )
            key = field.name if text else field.name.encode(encoding, errors)
            read = cast(Callable[[object], object], attrgetter(field.name))
            required = field.default is MISSING and field.default_factory is MISSING
            encoder = _encoder(cast(type[object], kind), field.name)
            compiled.append(
                _Field(
                    field.name,
                    key,
                    read,
                    encoder,
                    decode,
                    cast(type[object], kind),
                    required,
                    nullable,
                )
            )
        if not compiled:
            raise ValueError("A Redis record must have at least one stored field.")
        self._construct = cast(Callable[..., M], model)
        self._fields = tuple(compiled)
        self._by_name = {field.name: field for field in compiled}

    def encode(self, value: M, /) -> dict[FieldT, EncodableT]:
        result: dict[FieldT, EncodableT] = {}
        for field in self._fields:
            item = field.read(value)
            if item is not None or not field.nullable:
                result[field.key] = field.encode(item)
        return result

    def patch(self, values: Mapping[str, object], /) -> dict[FieldT, EncodableT]:
        return {name: self.encode_field(name, value) for name, value in values.items()}

    def _field(self, name: str, /) -> _Field:
        try:
            return self._by_name[name]
        except KeyError:
            raise ValueError(f"Unknown Redis record field {name!r}.") from None

    def encode_field(self, name: str, value: object, /) -> EncodableT:
        return self._field(name).encode(value)

    def number_field(self, name: str, kind: type[int] | type[float], /) -> None:
        if self._field(name).kind is not kind:
            raise ValueError(f"Expected a {kind.__name__} field for {name!r}.")

    def decode(self, values: Mapping[WireValue, WireValue], /) -> M:
        result: dict[str, object] = {}
        for field in self._fields:
            value = values.get(field.key)
            if value is not None:
                result[field.name] = field.decode(value)
            elif field.required:
                if not field.nullable:
                    raise ValueError(f"Missing Redis record field {field.name!r}.")
                result[field.name] = None
        return self._construct(**result)
