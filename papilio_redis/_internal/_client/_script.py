from __future__ import annotations

from collections.abc import Sequence

from redis.asyncio import Redis, RedisCluster
from redis.typing import EncodableT, KeyT

from .._errors._response import receive
from ._wire import Native, Value, Wire


class ScriptCommands(Wire[Value, Native]):
    async def eval(
        self,
        source: str | bytes,
        /,
        *,
        keys: Sequence[KeyT] = (),
        args: Sequence[EncodableT] = (),
        read_only: bool = False,
    ) -> object:
        size = len(keys)
        command = self._execute(
            "EVAL_RO" if read_only else "EVAL", source, size, *keys, *args
        )
        return await receive(command)

    async def evalsha(
        self,
        sha: str,
        /,
        *,
        keys: Sequence[KeyT] = (),
        args: Sequence[EncodableT] = (),
        read_only: bool = False,
    ) -> object:
        size = len(keys)
        command = self._execute(
            "EVALSHA_RO" if read_only else "EVALSHA", sha, size, *keys, *args
        )
        return await receive(command)

    async def fcall(
        self,
        name: str,
        /,
        *,
        keys: Sequence[KeyT] = (),
        args: Sequence[EncodableT] = (),
        read_only: bool = False,
    ) -> object:
        size = len(keys)
        command = self._execute(
            "FCALL_RO" if read_only else "FCALL", name, size, *keys, *args
        )
        return await receive(command)

    def script(self, source: str | bytes, /) -> Script:
        return Script(self.native, source)


class Script:
    def __init__(self, native: Redis | RedisCluster, source: str | bytes) -> None:
        self._native = native.register_script(source)

    async def __call__(
        self, *, keys: Sequence[KeyT] = (), args: Sequence[EncodableT] = ()
    ) -> object:
        command = self._native(keys=keys, args=args)
        return await receive(command)
