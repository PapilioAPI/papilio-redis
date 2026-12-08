from collections.abc import Awaitable
from datetime import timedelta
from typing import Protocol, TypeAlias, TypeVar, cast

from redis.typing import EncodableT

from .._client import Client, ClusterClient
from .._client._wire import Executor

V = TypeVar("V", str, bytes)
WireValue: TypeAlias = str | bytes
ClientOf: TypeAlias = Client[V] | ClusterClient[V]
StoreClient: TypeAlias = ClientOf[bytes] | ClientOf[str]
Id: TypeAlias = str | int
KeyId = TypeVar("KeyId", bound=Id)
MemberId = TypeVar("MemberId", bound=WireValue)
TTL: TypeAlias = int | timedelta


class StoreWire(Protocol):
    def execute(self, command: str, /, *args: EncodableT) -> Awaitable[object]: ...


class _IntegerCommand(Protocol):
    def __call__(self, command: str, /, *args: EncodableT) -> Awaitable[int]: ...


class Bound:
    def __init__(self, db: StoreClient, /, *, ns: str) -> None:
        if not ns:
            raise ValueError("A store namespace is required.")
        self._db = db
        self._prefix = f"{ns}:"
        self._run = db.execute
        self._int = cast(_IntegerCommand, self._run)
        self._native_command = cast(Executor, db.native).execute_command

    def key(self, id: Id, /) -> str:
        return f"{self._prefix}{id}"

    async def exists(self, id: Id, /) -> bool:
        count = await self._db.exists(self.key(id))
        return count == 1

    async def delete(self, id: Id, /) -> bool:
        count = await self._db.delete(self.key(id))
        return count == 1

    async def expire(self, id: Id, ttl: TTL, /) -> bool:
        return await self._db.pexpire(self.key(id), ttl)

    async def ttl_ms(self, id: Id, /) -> int:
        return await self._db.pttl(self.key(id))

    async def persist(self, id: Id, /) -> bool:
        return await self._db.persist(self.key(id))


def milliseconds(ttl: TTL, /) -> int:
    return ttl if isinstance(ttl, int) else ttl // timedelta(milliseconds=1)
