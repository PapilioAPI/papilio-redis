from dataclasses import dataclass
from datetime import timedelta
from typing import cast
from uuid import uuid4

from .._internal._algo._script import Script
from .._internal._algo._shared import AlgoClient, duration_ms

_BEGIN = Script("idempotency_begin.lua")
_FINISH = Script("idempotency_finish.lua")


class IdempotencyConflict(ValueError):
    """A different request fingerprint already owns this key."""


@dataclass(frozen=True, slots=True)
class IdempotencyLease:
    """The current owner's right to complete or abandon one request."""

    subject: str
    token: str


@dataclass(frozen=True, slots=True)
class Pending:
    retry_after_ms: int


@dataclass(frozen=True, slots=True)
class Replay:
    value: bytes


class Idempotency:
    """Coordinate one in-progress lease and replay its completed bytes."""

    def __init__(
        self,
        db: AlgoClient,
        /,
        *,
        prefix: str,
        lease_ttl: timedelta,
        result_ttl: timedelta,
        max_result_bytes: int = 64 * 1024,
    ) -> None:
        if db.decode_responses:
            raise ValueError("Idempotency requires a binary client.")
        if not prefix or max_result_bytes < 1:
            raise ValueError("A prefix and positive result size limit are required.")
        self._db = db
        self._prefix = f"{prefix}:idem:"
        self._lease_ms = duration_ms(lease_ttl)
        self._result_ms = duration_ms(result_ttl)
        self._max_result_bytes = max_result_bytes

    async def begin(
        self, subject: str, /, *, fingerprint: str
    ) -> IdempotencyLease | Pending | Replay:
        """Acquire, report a current owner, or return the stored result."""
        if not 1 <= len(fingerprint) <= 256:
            raise ValueError(
                "Use a nonempty request fingerprint of at most 256 characters."
            )
        token = uuid4().hex
        key = self._prefix + subject
        args = fingerprint, token, self._lease_ms
        reply = await _BEGIN.run(self._db, key, args)
        fields = cast(list[int | bytes], reply)
        match fields[0]:
            case 1:
                return IdempotencyLease(subject, token)
            case 2:
                number = cast(int, fields[1])
                return Pending(number)
            case 3:
                typed_value = cast(bytes, fields[1])
                return Replay(typed_value)
            case _:
                raise IdempotencyConflict("The key belongs to a different request.")

    async def complete(self, lease: IdempotencyLease, value: bytes, /) -> bool:
        """Save the result if the lease is still owned by this caller."""
        if len(value) > self._max_result_bytes:
            raise ValueError("The result exceeds the configured size limit.")
        key = self._prefix + lease.subject
        result = await _FINISH.run(self._db, key, (lease.token, self._result_ms, value))
        return result == 1

    async def abandon(self, lease: IdempotencyLease, /) -> bool:
        """Release an unfinished request only when another attempt is safe."""
        key = self._prefix + lease.subject
        result = await _FINISH.run(self._db, key, (lease.token, "abandon"))
        return result == 1
