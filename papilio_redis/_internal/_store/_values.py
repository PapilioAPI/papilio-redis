from collections.abc import Awaitable, Callable
from typing import Generic, Protocol, TypeVar, cast, overload

from redis.typing import KeyT

from ...store.codec import Codec
from ._base import Bound, ClientOf, StoreClient, StoreWire, WireValue

T = TypeVar("T")
Raw = TypeVar("Raw", covariant=True)


class ValueClient(StoreWire, Protocol[Raw]):
    def get(self, key: KeyT, /) -> Awaitable[Raw | None]: ...


def _wire_value(value: WireValue, /) -> WireValue:
    return value


class Values(Bound, Generic[T]):
    @overload
    def __init__(self, db: ValueClient[T], /, *, ns: str) -> None: ...

    @overload
    def __init__(self, db: ClientOf[bytes], /, *, ns: str, codec: Codec[T]) -> None: ...

    def __init__(
        self,
        db: ValueClient[T] | ClientOf[bytes],
        /,
        *,
        ns: str,
        codec: Codec[T] | None = None,
    ) -> None:
        client = cast(StoreClient, db)
        super().__init__(client, ns=ns)
        self._coded = codec is not None
        if codec is None:
            self._encode = cast(Callable[[T], WireValue], _wire_value)
            self._decode = cast(Callable[[WireValue], T], _wire_value)
        else:
            if client.decode_responses:
                raise ValueError("A binary codec requires a binary client.")
            self._encode = codec.encode
            self._decode = cast(Callable[[WireValue], T], codec.decode)

    def _value(self, result: object, /) -> T | None:
        if result is None:
            return None
        raw = cast(WireValue, result)
        return self._decode(raw)

    def _values(self, result: object, /) -> list[T]:
        return [self._decode(value) for value in cast(list[WireValue], result)]

    def _require_raw(self) -> None:
        if self._coded:
            raise TypeError("This operation requires a store without a codec.")
