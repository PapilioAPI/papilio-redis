from __future__ import annotations

from collections.abc import AsyncGenerator, Awaitable
from typing import Literal, Protocol, Unpack, cast, overload

from redis.asyncio import BlockingConnectionPool, ConnectionPool, Redis, Sentinel
from redis.asyncio import from_url as redis_from_url
from redis.asyncio.client import Pipeline, PubSub
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.typing import EncodableT

from .._errors._response import receive, receive_iter
from ._base import ClientBase, check_mode, check_url
from ._options import ClientOptions, SentinelOptions
from ._wire import Scanner, Value


class _PoolFactory(Protocol):
    def from_url(self, url: str, /, **options: object) -> ConnectionPool: ...


class _SentinelFactory(Protocol):
    def master_for(self, name: str, /, **options: object) -> Redis: ...
    def slave_for(self, name: str, /, **options: object) -> Redis: ...


class _StandaloneCommands(Protocol[Value]):
    def scan(
        self,
        cursor: int,
        match: str | bytes | None,
        count: int | None,
        *,
        _type: str | None,
    ) -> Awaitable[tuple[int, list[Value]]]: ...

    def pubsub(self, *, ignore_subscribe_messages: bool) -> PubSub: ...


class Client(ClientBase[Value, Redis]):
    """Typed async Redis or Valkey client for standalone and Sentinel nodes."""

    @staticmethod
    def _bind(native: Redis, *, text: bool, owns: bool) -> Client[bytes] | Client[str]:
        if text:
            return Client[str](native, owns_client=owns, text=True)
        return Client[bytes](native, owns_client=owns, text=False)

    @staticmethod
    @overload
    def from_url(
        url: str,
        /,
        *,
        decode_responses: Literal[True],
        **options: Unpack[ClientOptions],
    ) -> Client[str]: ...

    @staticmethod
    @overload
    def from_url(
        url: str,
        /,
        *,
        decode_responses: Literal[False] = False,
        **options: Unpack[ClientOptions],
    ) -> Client[bytes]: ...

    @staticmethod
    @overload
    def from_url(
        url: str, /, *, decode_responses: bool, **options: Unpack[ClientOptions]
    ) -> Client[bytes] | Client[str]: ...

    @staticmethod
    def from_url(
        url: str, /, *, decode_responses: bool = False, **options: Unpack[ClientOptions]
    ) -> Client[bytes] | Client[str]:
        check_url(url)
        backoff = NoBackoff()
        retry = Retry(backoff, 0)
        options.setdefault("retry", retry)
        pool_timeout = options.pop("pool_timeout", None)
        if pool_timeout is None:
            native = redis_from_url(
                url,
                decode_responses=decode_responses,
                legacy_responses=False,
                **options,
            )
        else:
            pool = cast(_PoolFactory, BlockingConnectionPool).from_url(
                url,
                timeout=pool_timeout,
                decode_responses=decode_responses,
                legacy_responses=False,
                **options,
            )
            native = Redis.from_pool(pool)
        return Client._bind(native, text=decode_responses, owns=True)

    @staticmethod
    @overload
    def borrow(native: Redis, /, *, decode_responses: Literal[True]) -> Client[str]: ...

    @staticmethod
    @overload
    def borrow(
        native: Redis, /, *, decode_responses: Literal[False] = False
    ) -> Client[bytes]: ...

    @staticmethod
    @overload
    def borrow(
        native: Redis, /, *, decode_responses: bool
    ) -> Client[bytes] | Client[str]: ...

    @staticmethod
    def borrow(
        native: Redis, /, *, decode_responses: bool = False
    ) -> Client[bytes] | Client[str]:
        check_mode(native, decode_responses)
        return Client._bind(native, text=decode_responses, owns=False)

    @staticmethod
    @overload
    def from_pool(
        pool: ConnectionPool, /, *, decode_responses: Literal[True]
    ) -> Client[str]: ...

    @staticmethod
    @overload
    def from_pool(
        pool: ConnectionPool, /, *, decode_responses: Literal[False] = False
    ) -> Client[bytes]: ...

    @staticmethod
    @overload
    def from_pool(
        pool: ConnectionPool, /, *, decode_responses: bool
    ) -> Client[bytes] | Client[str]: ...

    @staticmethod
    def from_pool(
        pool: ConnectionPool, /, *, decode_responses: bool = False
    ) -> Client[bytes] | Client[str]:
        native = Redis(connection_pool=pool)
        check_mode(native, decode_responses)
        return Client._bind(native, text=decode_responses, owns=True)

    @staticmethod
    @overload
    def from_sentinel(
        sentinel: Sentinel,
        name: str,
        /,
        *,
        replica: bool = False,
        decode_responses: Literal[True],
        **options: Unpack[SentinelOptions],
    ) -> Client[str]: ...

    @staticmethod
    @overload
    def from_sentinel(
        sentinel: Sentinel,
        name: str,
        /,
        *,
        replica: bool = False,
        decode_responses: Literal[False] = False,
        **options: Unpack[SentinelOptions],
    ) -> Client[bytes]: ...

    @staticmethod
    @overload
    def from_sentinel(
        sentinel: Sentinel,
        name: str,
        /,
        *,
        replica: bool = False,
        decode_responses: bool,
        **options: Unpack[SentinelOptions],
    ) -> Client[bytes] | Client[str]: ...

    @staticmethod
    def from_sentinel(
        sentinel: Sentinel,
        name: str,
        /,
        *,
        replica: bool = False,
        decode_responses: bool = False,
        **options: Unpack[SentinelOptions],
    ) -> Client[bytes] | Client[str]:
        factory = cast(_SentinelFactory, sentinel)
        connect = factory.slave_for if replica else factory.master_for
        backoff = NoBackoff()
        retry = Retry(backoff, 0)
        options.setdefault("retry", retry)
        native = connect(
            name, decode_responses=decode_responses, legacy_responses=False, **options
        )
        return Client._bind(native, text=decode_responses, owns=True)

    def pipeline(self, *, transaction: bool = True) -> Pipeline:
        return self.native.pipeline(transaction=transaction)

    def pubsub(self, *, ignore_subscribe_messages: bool = False) -> PubSub:
        return cast(_StandaloneCommands[Value], self.native).pubsub(
            ignore_subscribe_messages=ignore_subscribe_messages
        )

    async def scan(
        self,
        cursor: int = 0,
        /,
        *,
        match: str | bytes | None = None,
        count: int | None = None,
        kind: str | None = None,
    ) -> tuple[int, list[Value]]:
        commands = cast(_StandaloneCommands[Value], self.native)
        command = commands.scan(cursor, match, count, _type=kind)
        return await receive(command)

    def scan_iter(
        self,
        *,
        match: str | bytes | None = None,
        count: int | None = None,
        kind: str | None = None,
    ) -> AsyncGenerator[Value, None]:
        keys = cast(Scanner[Value], self.native).scan_iter(match, count, _type=kind)
        return receive_iter(keys)

    async def execute(self, command: str, /, *args: EncodableT) -> object:
        pending = self._execute(command, *args)
        return await receive(pending)
