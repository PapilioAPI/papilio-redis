from typing import cast

from .._internal._store._base import Bound, ClientOf, Id, WireValue


class LargeObject(Bound):
    """Experimental TCP facade for the Valkey Large Object module. No RDMA."""

    def __init__(self, db: ClientOf[bytes], /, *, ns: str) -> None:
        if db.decode_responses:
            raise ValueError("LargeObject requires a binary client.")
        super().__init__(db, ns=ns)

    async def get(self, id: Id, /) -> bytes | None:
        key = self.key(id)
        reply = await self._run("BLOB.TCP_GET", key)
        return cast(bytes | None, reply)

    async def write(self, id: Id, value: bytes, /) -> bool:
        key = self.key(id)
        reply = await self._run("BLOB.TCP_SET", key, value)
        return bool(reply)

    async def length(self, id: Id, /) -> int | None:
        key = self.key(id)
        reply = await self._run("BLOB.INFO", key, "LEN")
        return cast(int | None, reply)

    async def checksum(self, id: Id, /) -> int | None:
        key = self.key(id)
        reply = await self._run("BLOB.INFO", key, "CRC")
        return cast(int | None, reply)

    async def tier(self, id: Id, /) -> WireValue | None:
        key = self.key(id)
        reply = await self._run("BLOB.INFO", key, "TIER")
        return cast(WireValue | None, reply)
