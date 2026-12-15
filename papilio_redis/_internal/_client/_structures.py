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
        typed_fields = cast(dict[FieldT, EncodableT], fields)
        command = self.native.xadd(
            key,
            typed_fields,
            id=id,
            maxlen=maxlen,
            approximate=approximate,
            minid=minid,
            nomkstream=nomkstream,
        )
        reply = await receive(command)
        return cast(Value | None, reply)

    async def xrange(
        self,
        key: KeyT,
        start: StreamIdT = "-",
        end: StreamIdT = "+",
        /,
        *,
        count: int | None = None,
    ) -> list[StreamEntry[Value]]:
        command = self.native.xrange(key, start, end, count)
        result = await receive(command)
        return cast(list[StreamEntry[Value]], result) if result is not None else []

    async def xread(
        self,
        streams: dict[KeyT, StreamIdT],
        /,
        *,
        count: int | None = None,
        block: int | None = None,
    ) -> dict[Value, list[StreamEntry[Value]]]:
        command = self.native.xread(streams, count=count, block=block)
        result = await receive(command)
        return cast(dict[Value, list[StreamEntry[Value]]], result) if result else {}

    async def xack(self, key: KeyT, group: str | bytes, /, *ids: StreamIdT) -> int:
        command = self.native.xack(key, group, *ids)
        return await receive(command)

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
        command = self.native.xreadgroup(
            group, consumer, streams, count=count, block=block, noack=noack
        )
        result = await receive(command)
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
        command = self.native.xgroup_create(key, group, id=id, mkstream=mkstream)
        return await receive(command)

    async def xlen(self, key: KeyT, /) -> int:
        command = self.native.xlen(key)
        return await receive(command)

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
        command = self.native.geoadd(
            key, (longitude, latitude, member), nx=nx, xx=xx, ch=ch
        )
        return await receive(command)

    async def getbit(self, key: KeyT, offset: int, /) -> int:
        command = self.native.getbit(key, offset)
        return await receive(command)

    async def setbit(self, key: KeyT, offset: int, value: int, /) -> int:
        command = self.native.setbit(key, offset, value)
        return await receive(command)

    async def bitcount(
        self,
        key: KeyT,
        start: int | None = None,
        end: int | None = None,
        /,
        *,
        mode: str | None = None,
    ) -> int:
        command = self.native.bitcount(key, start, end, mode)
        return await receive(command)

    async def bitfield_get(
        self,
        key: KeyT,
        encoding: str,
        offset: int | str,
        /,
    ) -> int:
        command = self._execute("BITFIELD_RO", key, "GET", encoding, offset)
        reply = await receive(command)
        (value,) = cast(list[int], reply)
        return value

    async def pfadd(self, key: KeyT, /, *values: str | bytes) -> int:
        command = self.native.pfadd(key, *values)
        return await receive(command)

    async def pfcount(self, *keys: KeyT) -> int:
        command = self.native.pfcount(*keys)
        return await receive(command)

    async def pfmerge(self, destination: KeyT, /, *sources: KeyT) -> bool:
        command = self.native.pfmerge(destination, *sources)
        return await receive(command)
