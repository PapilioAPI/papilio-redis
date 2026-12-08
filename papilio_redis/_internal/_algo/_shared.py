from datetime import timedelta
from typing import TypeAlias

from .._client import Client, ClusterClient

AlgoClient: TypeAlias = (
    Client[bytes] | Client[str] | ClusterClient[bytes] | ClusterClient[str]
)
_MS = timedelta(milliseconds=1)
_MAX_UNITS = (1 << 52) - 1


def duration_ms(duration: timedelta, /) -> int:
    length, remainder = divmod(duration, _MS)
    if length < 1 or remainder:
        raise ValueError(
            "The duration must be a positive whole number of milliseconds."
        )
    return length


def check_units(*values: int) -> None:
    if max(values) > _MAX_UNITS:
        raise ValueError("The policy exceeds exact Redis Lua arithmetic.")
