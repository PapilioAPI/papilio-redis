from typing import Literal, NamedTuple, TypeAlias, cast

from .._internal._store._base import Bound, Id

Offset: TypeAlias = int | str


class BitGet(NamedTuple):
    encoding: str
    offset: Offset

    command = "GET"


class BitSet(NamedTuple):
    encoding: str
    offset: Offset
    value: int

    command = "SET"


class BitIncr(NamedTuple):
    encoding: str
    offset: Offset
    amount: int

    command = "INCRBY"


class Overflow(NamedTuple):
    policy: Literal["WRAP", "SAT", "FAIL"]

    command = "OVERFLOW"


class BitField(Bound):
    """Operate on packed integers without reading a whole string."""

    async def get(self, id: Id, encoding: str, offset: Offset, /) -> int:
        return await self._db.bitfield_get(self.key(id), encoding, offset)

    async def read(self, id: Id, /, *operations: BitGet) -> list[int]:
        args = (token for op in operations for token in ("GET", *op))
        return (
            cast(list[int], await self._run("BITFIELD_RO", self.key(id), *args))
            if operations
            else []
        )

    async def apply(
        self, id: Id, /, *operations: BitGet | BitSet | BitIncr | Overflow
    ) -> list[int | None]:
        args = (token for op in operations for token in (op.command, *op))
        return (
            cast(list[int | None], await self._run("BITFIELD", self.key(id), *args))
            if operations
            else []
        )
