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
        return (
            streams_reply(
                self._decode_optional,
                await self._db.xreadgroup(
                    group, consumer, keys, count=count, block=block_ms, noack=no_ack
                ),
            )
            if keys
            else []
        )

    async def create_group(
        self,
        key: Id,
        group: WireValue,
        /,
        *,
        id: StreamIdT = "$",
        make_stream: bool = False,
    ) -> bool:
        return await self._db.xgroup_create(
            self.key(key), group, id=id, mkstream=make_stream
        )

    async def destroy_group(self, key: Id, group: WireValue, /) -> bool:
        return bool(await self._run("XGROUP DESTROY", self.key(key), group))

    async def ack(self, key: Id, group: WireValue, /, *ids: StreamIdT) -> int:
        return await self._db.xack(self.key(key), group, *ids) if ids else 0

    async def ack_delete(
        self,
        key: Id,
        group: WireValue,
        /,
        *ids: StreamIdT,
        policy: Literal["KEEPREF", "DELREF", "ACKED"] = "KEEPREF",
    ) -> list[int]:
        """Run native XACKDEL (Redis 8.2+, Valkey 9.2+)."""
        return (
            cast(
                list[int],
                await self._run(
                    "XACKDEL", self.key(key), group, policy, "IDS", len(ids), *ids
                ),
            )
            if ids
            else []
        )

    async def pending(self, key: Id, group: WireValue, /) -> Pending:
        return pending_reply(await self._run("XPENDING", self.key(key), group))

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
        rows = await receive(self._native_command("XPENDING", *args, parse_detail=True))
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
        return (
            entries(
                self._decode,
                await self._run(
                    "XCLAIM", self.key(key), group, consumer, idle_ms, *ids
                ),
            )
            if ids
            else []
        )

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
        return auto_claim_reply(
            self._decode,
            await self._run(
                "XAUTOCLAIM", self.key(key), group, consumer, idle_ms, start, *options
            ),
        )
