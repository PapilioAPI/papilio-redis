from collections.abc import Awaitable, Callable, Mapping
from typing import Generic, Protocol, TypeVar, cast, overload

from redis.typing import EncodableT, FieldT, KeyT

from ...store.model import Model
from ._base import Bound, StoreClient, StoreWire, WireValue
from ._record import Record

T = TypeVar("T", bound=Model | dict[bytes, bytes] | dict[str, str])
Raw = TypeVar("Raw", covariant=True)
Fields = dict[WireValue, WireValue]


class RecordClient(StoreWire, Protocol[Raw]):
    def hgetall(self, key: KeyT, /) -> Awaitable[Raw]: ...


class Records(Bound, Generic[T]):
    @overload
    def __init__(self, db: RecordClient[T], /, *, ns: str) -> None: ...

    @overload
    def __init__(
        self, db: StoreClient, model: type[T], /, *, ns: str | None = None
    ) -> None: ...

    def __init__(
        self,
        db: RecordClient[T] | StoreClient,
        model: type[T] | None = None,
        /,
        *,
        ns: str | None = None,
    ) -> None:
        client = cast(StoreClient, db)
        if model is not None and not issubclass(model, Model):
            raise TypeError("Use a dataclass subclass of store.Model.")
        super().__init__(
            client, ns=(model.ns if model is not None and ns is None else ns or "")
        )
        if model is None:
            self._encode = cast(Callable[[T], dict[FieldT, EncodableT]], _raw)
            self._decode = cast(Callable[[Fields], T], _raw)
            self._patch = cast(
                Callable[[Mapping[str, object]], dict[FieldT, EncodableT]], dict
            )
            self._field = cast(Callable[[str, object], EncodableT], _raw_field)
            self._number_field = _raw_number_field
        else:
            record = Record(client, model)
            self._encode = cast(Callable[[T], dict[FieldT, EncodableT]], record.encode)
            self._decode = cast(Callable[[Fields], T], record.decode)
            self._patch = record.patch
            self._field = record.encode_field
            self._number_field = record.number_field

    def _decode_optional(self, fields: Fields, /) -> T | None:
        return self._decode(fields) if fields else None

    def _write_fields(self, record: T, /) -> dict[FieldT, EncodableT]:
        fields = self._encode(record)
        if not fields:
            raise ValueError("A write requires at least one stored field.")
        return fields


def _raw(fields: object, /) -> object:
    return fields


def _raw_field(name: str, value: object, /) -> object:
    return value


def _raw_number_field(name: str, kind: type[int] | type[float], /) -> None:
    pass
