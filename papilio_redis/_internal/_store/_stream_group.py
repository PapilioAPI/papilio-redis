from collections.abc import Mapping
from typing import Literal, cast

from redis.typing import EncodableT, KeyT, StreamIdT

from .._errors._response import receive
from ._base import Id, KeyId, WireValue
from ._records import Records, T
from ._stream_reply import (
    AutoClaim,
    Entry,
    Pending,
    PendingEntry,
    StreamEntries,
    auto_claim_reply,
    entries,
    pending_entries_reply,
    pending_reply,
)
from ._stream_reply import (
    streams as streams_reply,
)


class StreamGroups(Records[T]):
    """Consumer group commands on the stream's existing record binding."""

    async def read_group(
        self,
        group: str,
        consumer: str,
        streams: Mapping[KeyId, StreamIdT],
        /,
        *,
        count: int | None = None,
        block_ms: int | None = None,
        no_ack: bool = False,
    ) -> list[StreamEntries[T | None]]:
        keys: dict[KeyT, StreamIdT] = {self.key(key): id for key, id in streams.items()}
        if not keys:
            return []
        reply = await self._db.xreadgroup(
            group, consumer, keys, count=count, block=block_ms, noack=no_ack
        )
        return streams_reply(self._decode_optional, reply)

    async def create_group(
        self,
        key: Id,
        group: WireValue,
        /,
        *,
        id: StreamIdT = "$",
        make_stream: bool = False,
    ) -> bool:
        stream_key = self.key(key)
        return await self._db.xgroup_create(
            stream_key, group, id=id, mkstream=make_stream
        )

    async def destroy_group(self, key: Id, group: WireValue, /) -> bool:
        stream_key = self.key(key)
        reply = await self._run("XGROUP DESTROY", stream_key, group)
        return bool(reply)

    async def ack(self, key: Id, group: WireValue, /, *ids: StreamIdT) -> int:
        if not ids:
            return 0
        stream_key = self.key(key)
        return await self._db.xack(stream_key, group, *ids)

    async def ack_delete(
        self,
        key: Id,
        group: WireValue,
        /,
        *ids: StreamIdT,
        policy: Literal["KEEPREF", "DELREF", "ACKED"] = "KEEPREF",
    ) -> list[int]:
        """Run native XACKDEL (Redis 8.2+, Valkey 9.2+)."""
        if not ids:
            return []
        stream_key = self.key(key)
        size = len(ids)
        reply = await self._run("XACKDEL", stream_key, group, policy, "IDS", size, *ids)
        return cast(list[int], reply)

    async def pending(self, key: Id, group: WireValue, /) -> Pending:
        stream_key = self.key(key)
        reply = await self._run("XPENDING", stream_key, group)
        return pending_reply(reply)

    async def pending_entries(
        self,
        key: Id,
        group: WireValue,
        count: int,
        /,
        *,
        start: StreamIdT = "-",
        end: StreamIdT = "+",
        consumer: WireValue | None = None,
        idle_ms: int | None = None,
    ) -> list[PendingEntry]:
        # redis-py needs a callback option to distinguish the two XPENDING forms.
        args: list[EncodableT] = [self.key(key), group]
        if idle_ms is not None:
            args.extend(("IDLE", idle_ms))
        args.extend((start, end, count))
        if consumer is not None:
            args.append(consumer)
        command = self._native_command("XPENDING", *args, parse_detail=True)
        rows = await receive(command)
        return pending_entries_reply(rows)

    async def claim(
        self,
        key: Id,
        group: WireValue,
        consumer: WireValue,
        idle_ms: int,
        /,
        *ids: StreamIdT,
    ) -> list[Entry[T]]:
        if not ids:
            return []
        stream_key = self.key(key)
        reply = await self._run("XCLAIM", stream_key, group, consumer, idle_ms, *ids)
        return entries(self._decode, reply)

    async def auto_claim(
        self,
        key: Id,
        group: WireValue,
        consumer: WireValue,
        idle_ms: int,
        start: StreamIdT = "0-0",
        /,
        *,
        count: int | None = None,
    ) -> AutoClaim[T]:
        options = ("COUNT", count) if count is not None else ()
        stream_key = self.key(key)
        reply = await self._run(
            "XAUTOCLAIM", stream_key, group, consumer, idle_ms, start, *options
        )
        return auto_claim_reply(self._decode, reply)
