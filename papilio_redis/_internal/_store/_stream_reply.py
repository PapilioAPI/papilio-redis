from collections.abc import Callable
from typing import Generic, NamedTuple, TypedDict, TypeVar, cast

from ._base import WireValue
from ._records import Fields

T = TypeVar("T")


class Entry(NamedTuple, Generic[T]):
    id: WireValue
    payload: T


class StreamEntries(NamedTuple, Generic[T]):
    key: WireValue
    entries: list[Entry[T]]


class PendingEntry(NamedTuple):
    id: WireValue
    consumer: WireValue
    idle_ms: int
    deliveries: int


class AutoClaim(NamedTuple, Generic[T]):
    next_id: WireValue
    entries: list[Entry[T]]
    deleted_ids: list[WireValue]


class Pending(NamedTuple):
    total: int
    first: WireValue | None
    last: WireValue | None
    consumers: dict[WireValue, int]


class _PendingConsumer(TypedDict):
    name: WireValue
    pending: int


class _Pending(TypedDict):
    pending: int
    min: WireValue | None
    max: WireValue | None
    consumers: list[_PendingConsumer]


class _PendingRow(TypedDict):
    message_id: WireValue
    consumer: WireValue
    time_since_delivered: int
    times_delivered: int


def entries(decode: Callable[[Fields], T], rows: object, /) -> list[Entry[T]]:
    result: list[Entry[T]] = []
    for id, fields in cast(list[tuple[WireValue, Fields]], rows):
        payload = decode(fields)
        entry = Entry(id, payload)
        result.append(entry)
    return result


def streams(decode: Callable[[Fields], T], rows: object, /) -> list[StreamEntries[T]]:
    result: list[StreamEntries[T]] = []
    for key, values in cast(dict[WireValue, object], rows).items():
        messages = entries(decode, values)
        stream = StreamEntries(key, messages)
        result.append(stream)
    return result


def pending_reply(response: object, /) -> Pending:
    raw = cast(_Pending, response)
    return Pending(
        raw["pending"],
        raw["min"],
        raw["max"],
        {item["name"]: item["pending"] for item in raw["consumers"]},
    )


def pending_entries_reply(response: object, /) -> list[PendingEntry]:
    return [
        PendingEntry(
            r["message_id"],
            r["consumer"],
            r["time_since_delivered"],
            r["times_delivered"],
        )
        for r in cast(list[_PendingRow], response)
    ]


def auto_claim_reply(
    decode: Callable[[Fields], T], response: object, /
) -> AutoClaim[T]:
    next_id, rows, deleted = cast(tuple[WireValue, object, list[WireValue]], response)
    messages = entries(decode, rows)
    return AutoClaim(next_id, messages, deleted)
