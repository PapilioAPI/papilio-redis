from collections.abc import Mapping
from typing import cast

from redis.typing import EncodableT, KeyT, StreamIdT

from .._internal._store._base import Id, KeyId, WireValue
from .._internal._store._records import T
from .._internal._store._stream_group import StreamGroups
from .._internal._store._stream_reply import Entry, StreamEntries, entries
from .._internal._store._stream_reply import streams as streams_reply


class Stream(StreamGroups[T]):
    """Stream messages with independent native IDs and flat payloads."""

    async def append(
        self,
        key: Id,
        record: T,
        /,
        *,
        id: StreamIdT = "*",
        maxlen: int | None = None,
        approximate: bool = True,
        minid: StreamIdT | None = None,
        no_create: bool = False,
    ) -> WireValue | None:
        stream_key = self.key(key)
        stored_fields = self._write_fields(record)
        return await self._db.xadd(
            stream_key,
            stored_fields,
            id=id,
            maxlen=maxlen,
            approximate=approximate,
            minid=minid,
            nomkstream=no_create,
        )

    async def range(
        self,
        key: Id,
        start: StreamIdT = "-",
        end: StreamIdT = "+",
        /,
        *,
        reverse: bool = False,
        count: int | None = None,
    ) -> list[Entry[T]]:
        stream_key = self.key(key)
        if reverse:
            options = ("COUNT", count) if count is not None else ()
            rows = await self._run("XREVRANGE", stream_key, end, start, *options)
        else:
            rows = await self._db.xrange(stream_key, start, end, count=count)
        return entries(self._decode, rows) if rows else []

    async def read(
        self,
        streams: Mapping[KeyId, StreamIdT],
        /,
        *,
        count: int | None = None,
        block_ms: int | None = None,
    ) -> list[StreamEntries[T]]:
        keys: dict[KeyT, StreamIdT] = {self.key(key): id for key, id in streams.items()}
        if not keys:
            return []
        reply = await self._db.xread(keys, count=count, block=block_ms)
        return streams_reply(self._decode, reply)

    async def remove(self, key: Id, /, *ids: StreamIdT) -> int:
        if not ids:
            return 0
        stream_key = self.key(key)
        return await self._int("XDEL", stream_key, *ids)

    async def length(self, key: Id, /) -> int:
        stream_key = self.key(key)
        return await self._db.xlen(stream_key)

    async def trim(
        self,
        key: Id,
        /,
        *,
        maxlen: int | None = None,
        minid: StreamIdT | None = None,
        approximate: bool = True,
        limit: int | None = None,
    ) -> int:
        if (maxlen is None) == (minid is None):
            raise ValueError("Provide exactly one of maxlen and minid.")
        args: list[EncodableT] = [
            "MAXLEN" if minid is None else "MINID",
            "~" if approximate else "=",
        ]
        args.append(cast(int, maxlen) if minid is None else minid)
        if limit is not None:
            args.extend(("LIMIT", limit))
        stream_key = self.key(key)
        return await self._int("XTRIM", stream_key, *args)
