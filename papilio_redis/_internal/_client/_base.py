from collections.abc import Mapping
from types import TracebackType
from typing import Protocol, Self, cast
from urllib.parse import parse_qs, urlsplit

from redis.asyncio import Redis, RedisCluster
from redis.commands.redismodules import AsyncRedisModuleCommands

from .._errors._response import receive
from ._collections import CollectionCommands
from ._keys import KeyCommands
from ._script import ScriptCommands
from ._structures import StructureCommands
from ._wire import Executor, Native, Value


class _Configured(Protocol):
    def get_connection_kwargs(self) -> Mapping[str, object]: ...


class ClientBase(
    KeyCommands[Value, Native],
    CollectionCommands[Value, Native],
    StructureCommands[Value, Native],
    ScriptCommands[Value, Native],
):
    def __init__(self, native: Native, *, owns_client: bool, text: bool) -> None:
        self._native = native
        self._execute = cast(Executor, native).execute_command
        self._owns_client = owns_client
        self._text = text

    @property
    def decode_responses(self) -> bool:
        return self._text

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        if self._owns_client:
            await self.native.aclose()

    async def ping(self) -> bool:
        command = self._execute("PING")
        reply = await receive(command)
        return cast(bool, reply)

    async def time(self) -> tuple[int, int]:
        command = self._execute("TIME")
        reply = await receive(command)
        return cast(tuple[int, int], reply)

    @property
    def modules(self) -> AsyncRedisModuleCommands:
        """Return the driver's async command groups for optional server features."""
        return self.native


def check_url(url: str) -> None:
    if {"decode_responses", "legacy_responses"} & parse_qs(
        urlsplit(url).query, keep_blank_values=True
    ).keys():
        raise ValueError("Set the client response mode outside the connection URL.")


def check_mode(native: Redis | RedisCluster, text: bool) -> None:
    if native.get_encoder().decode_responses != text:
        raise ValueError("The native client uses a different decode_responses setting.")
    if cast(_Configured, native).get_connection_kwargs().get("legacy_responses", True):
        raise ValueError(
            "Typed clients require the native legacy_responses=False option."
        )
