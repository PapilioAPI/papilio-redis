from typing import TypeAlias, TypeVar, cast

from redis.typing import EncodableT, FieldT, KeyT, StreamIdT

from .._errors._response import receive
from ._wire import Native, Value, Wire

V = TypeVar("V", bound=bytes | str)
Field = TypeVar("Field", bound=FieldT)
FieldValue = TypeVar("FieldValue", bound=EncodableT)
StreamEntry: TypeAlias = tuple[V, dict[V, V]]


class StructureCommands(Wire[Value, Native]):
    async def xadd(
        self,
        key: KeyT,
        fields: dict[Field, FieldValue],
        /,
        *,
        id: StreamIdT = "*",
        maxlen: int | None = None,
        approximate: bool = True,
        minid: StreamIdT | None = None,
        nomkstream: bool = False,
    ) -> Value | None:
        return cast(
            Value | None,
            await receive(
                self.native.xadd(
                    key,
                    cast(dict[FieldT, EncodableT], fields),
                    id=id,
                    maxlen=maxlen,
                    approximate=approximate,
                    minid=minid,
                    nomkstream=nomkstream,
                )
            ),
        )

    async def xrange(
        self,
        key: KeyT,
        start: StreamIdT = "-",
        end: StreamIdT = "+",
        /,
        *,
        count: int | None = None,
    ) -> list[StreamEntry[Value]]:
        result = await receive(self.native.xrange(key, start, end, count))
        return cast(list[StreamEntry[Value]], result) if result is not None else []

    async def xread(
        self,
        streams: dict[KeyT, StreamIdT],
        /,
        *,
        count: int | None = None,
        block: int | None = None,
    ) -> dict[Value, list[StreamEntry[Value]]]:
        result = await receive(self.native.xread(streams, count=count, block=block))
        return cast(dict[Value, list[StreamEntry[Value]]], result) if result else {}

    async def xack(self, key: KeyT, group: str | bytes, /, *ids: StreamIdT) -> int:
        return await receive(self.native.xack(key, group, *ids))

    async def xreadgroup(
        self,
        group: str,
        consumer: str,
        streams: dict[KeyT, StreamIdT],
        /,
        *,
        count: int | None = None,
        block: int | None = None,
        noack: bool = False,
    ) -> dict[Value, list[StreamEntry[Value]]]:
        result = await receive(
            self.native.xreadgroup(
                group, consumer, streams, count=count, block=block, noack=noack
            )
        )
        return cast(dict[Value, list[StreamEntry[Value]]], result) if result else {}

    async def xgroup_create(
        self,
        key: KeyT,
        group: str | bytes,
        /,
        *,
        id: StreamIdT = "$",
        mkstream: bool = False,
    ) -> bool:
        return await receive(
            self.native.xgroup_create(key, group, id=id, mkstream=mkstream)
        )

    async def xlen(self, key: KeyT, /) -> int:
        return await receive(self.native.xlen(key))

    async def geoadd(
        self,
        key: KeyT,
        longitude: float,
        latitude: float,
        member: str | bytes,
        /,
        *,
        nx: bool = False,
        xx: bool = False,
        ch: bool = False,
    ) -> int:
        return await receive(
            self.native.geoadd(key, (longitude, latitude, member), nx=nx, xx=xx, ch=ch)
        )

    async def getbit(self, key: KeyT, offset: int, /) -> int:
        return await receive(self.native.getbit(key, offset))

    async def setbit(self, key: KeyT, offset: int, value: int, /) -> int:
        return await receive(self.native.setbit(key, offset, value))

    async def bitcount(
        self,
        key: KeyT,
        start: int | None = None,
        end: int | None = None,
        /,
        *,
        mode: str | None = None,
    ) -> int:
        return await receive(self.native.bitcount(key, start, end, mode))

    async def bitfield_get(
        self,
        key: KeyT,
        encoding: str,
        offset: int | str,
        /,
    ) -> int:
        (value,) = cast(
            list[int],
            await receive(self._execute("BITFIELD_RO", key, "GET", encoding, offset)),
        )
        return value

    async def pfadd(self, key: KeyT, /, *values: str | bytes) -> int:
        return await receive(self.native.pfadd(key, *values))

    async def pfcount(self, *keys: KeyT) -> int:
        return await receive(self.native.pfcount(*keys))

    async def pfmerge(self, destination: KeyT, /, *sources: KeyT) -> bool:
        return await receive(self.native.pfmerge(destination, *sources))
