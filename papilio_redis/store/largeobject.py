from typing import cast

from .._internal._store._base import Bound, ClientOf, Id, WireValue


class LargeObject(Bound):
    """Experimental TCP facade for the Valkey Large Object module. No RDMA."""

    def __init__(self, db: ClientOf[bytes], /, *, ns: str) -> None:
        if db.decode_responses:
            raise ValueError("LargeObject requires a binary client.")
        super().__init__(db, ns=ns)

    async def get(self, id: Id, /) -> bytes | None:
        return cast(bytes | None, await self._run("BLOB.TCP_GET", self.key(id)))

    async def write(self, id: Id, value: bytes, /) -> bool:
        return bool(await self._run("BLOB.TCP_SET", self.key(id), value))

    async def length(self, id: Id, /) -> int | None:
        return cast(int | None, await self._run("BLOB.INFO", self.key(id), "LEN"))

    async def checksum(self, id: Id, /) -> int | None:
        return cast(int | None, await self._run("BLOB.INFO", self.key(id), "CRC"))

    async def tier(self, id: Id, /) -> WireValue | None:
        return cast(
            WireValue | None, await self._run("BLOB.INFO", self.key(id), "TIER")
        )
