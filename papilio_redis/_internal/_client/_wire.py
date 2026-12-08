from collections.abc import AsyncGenerator, Awaitable, Callable
from typing import Generic, Protocol, TypeVar

from redis.asyncio import Redis, RedisCluster
from redis.typing import EncodableT

Value = TypeVar("Value", bound=bytes | str)
Result = TypeVar("Result", bound=bytes | str, covariant=True)
Native = TypeVar("Native", Redis, RedisCluster)


class Executor(Protocol):
    def execute_command(
        self, *args: EncodableT, **options: object
    ) -> Awaitable[object]: ...


class Scanner(Protocol[Result]):
    def scan_iter(
        self,
        match: str | bytes | None,
        count: int | None,
        *,
        _type: str | None,
    ) -> AsyncGenerator[Result, None]: ...


class Wire(Generic[Value, Native]):
    _native: Native
    _execute: Callable[..., Awaitable[object]]

    @property
    def native(self) -> Native:
        return self._native
