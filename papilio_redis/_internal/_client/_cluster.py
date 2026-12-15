from __future__ import annotations

from collections.abc import AsyncGenerator, Mapping, Sequence
from typing import Literal, Unpack, cast, overload

from redis.asyncio import RedisCluster
from redis.asyncio.cluster import ClusterNode, ClusterPipeline, ClusterPubSub
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.typing import AnyKeyT, EncodableT, KeyT

from .._errors._response import receive, receive_iter
from ._base import ClientBase, check_mode, check_url
from ._options import ClusterOptions
from ._wire import Scanner, Value


class ClusterClient(ClientBase[Value, RedisCluster]):
    """Typed async Redis or Valkey Cluster client."""

    @staticmethod
    @overload
    def from_url(
        url: str,
        /,
        *,
        decode_responses: Literal[True],
        **options: Unpack[ClusterOptions],
    ) -> ClusterClient[str]: ...

    @staticmethod
    @overload
    def from_url(
        url: str,
        /,
        *,
        decode_responses: Literal[False] = False,
        **options: Unpack[ClusterOptions],
    ) -> ClusterClient[bytes]: ...

    @staticmethod
    @overload
    def from_url(
        url: str, /, *, decode_responses: bool, **options: Unpack[ClusterOptions]
    ) -> ClusterClient[bytes] | ClusterClient[str]: ...

    @staticmethod
    def from_url(
        url: str,
        /,
        *,
        decode_responses: bool = False,
        **options: Unpack[ClusterOptions],
    ) -> ClusterClient[bytes] | ClusterClient[str]:
        check_url(url)
        backoff = NoBackoff()
        retry = Retry(backoff, 0)
        options.setdefault("retry", retry)
        native = RedisCluster.from_url(
            url, decode_responses=decode_responses, legacy_responses=False, **options
        )
        if decode_responses:
            return ClusterClient[str](native, owns_client=True, text=True)
        return ClusterClient[bytes](native, owns_client=True, text=False)

    @staticmethod
    @overload
    def borrow(
        native: RedisCluster, /, *, decode_responses: Literal[True]
    ) -> ClusterClient[str]: ...

    @staticmethod
    @overload
    def borrow(
        native: RedisCluster, /, *, decode_responses: Literal[False] = False
    ) -> ClusterClient[bytes]: ...

    @staticmethod
    @overload
    def borrow(
        native: RedisCluster, /, *, decode_responses: bool
    ) -> ClusterClient[bytes] | ClusterClient[str]: ...

    @staticmethod
    def borrow(
        native: RedisCluster, /, *, decode_responses: bool = False
    ) -> ClusterClient[bytes] | ClusterClient[str]:
        check_mode(native, decode_responses)
        if decode_responses:
            return ClusterClient[str](native, owns_client=False, text=True)
        return ClusterClient[bytes](native, owns_client=False, text=False)

    async def execute(
        self,
        command: str,
        /,
        *args: EncodableT,
        target_nodes: str | ClusterNode | list[ClusterNode] | None = None,
    ) -> object:
        pending = self._execute(command, *args, target_nodes=target_nodes)
        return await receive(pending)

    def pipeline(self, *, transaction: bool = False) -> ClusterPipeline:
        return self.native.pipeline(transaction=transaction)

    def pubsub(self, *, ignore_subscribe_messages: bool = False) -> ClusterPubSub:
        return self.native.pubsub(ignore_subscribe_messages=ignore_subscribe_messages)

    def scan_iter(
        self,
        *,
        match: str | bytes | None = None,
        count: int | None = None,
        kind: str | None = None,
    ) -> AsyncGenerator[Value, None]:
        keys = cast(Scanner[Value], self.native).scan_iter(match, count, _type=kind)
        return receive_iter(keys)

    async def mget_nonatomic(self, keys: Sequence[KeyT], /) -> list[Value | None]:
        command = self.native.mget_nonatomic(keys)
        reply = await receive(command)
        return cast(list[Value | None], reply)

    async def mset_nonatomic(
        self, values: Mapping[AnyKeyT, EncodableT], /
    ) -> list[bool]:
        command = self.native.mset_nonatomic(values)
        return await receive(command)
