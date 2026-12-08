from typing import cast

from redis.typing import EncodableT

from .._internal._store._base import Bound, Id, WireValue
from .._internal._store._reply import info


class Bloom(Bound):
    """Probabilistic membership on Redis Bloom or the Valkey Bloom module."""

    async def reserve(
        self,
        id: Id,
        error_rate: float,
        capacity: int,
        /,
        *,
        expansion: int | None = None,
        non_scaling: bool = False,
    ) -> bool:
        args: list[EncodableT] = []
        if expansion is not None:
            args.extend(("EXPANSION", expansion))
        if non_scaling:
            args.append("NONSCALING")
        return bool(
            await self._run("BF.RESERVE", self.key(id), error_rate, capacity, *args)
        )

    async def add(self, id: Id, member: WireValue, /) -> bool:
        return bool(await self._run("BF.ADD", self.key(id), member))

    async def add_many(self, id: Id, /, *members: WireValue) -> list[bool]:
        return (
            self._flags(await self._run("BF.MADD", self.key(id), *members))
            if members
            else []
        )

    async def insert(
        self,
        id: Id,
        /,
        *members: WireValue,
        capacity: int | None = None,
        error_rate: float | None = None,
        expansion: int | None = None,
        no_create: bool = False,
        non_scaling: bool = False,
    ) -> list[bool]:
        if not members:
            return []
        args: list[EncodableT] = []
        for flag, value in (
            ("CAPACITY", capacity),
            ("ERROR", error_rate),
            ("EXPANSION", expansion),
        ):
            if value is not None:
                args.extend((flag, value))
        if no_create:
            args.append("NOCREATE")
        if non_scaling:
            args.append("NONSCALING")
        return self._flags(
            await self._run("BF.INSERT", self.key(id), *args, "ITEMS", *members)
        )

    async def contains(self, id: Id, member: WireValue, /) -> bool:
        return bool(await self._run("BF.EXISTS", self.key(id), member))

    async def contains_many(self, id: Id, /, *members: WireValue) -> list[bool]:
        return (
            self._flags(await self._run("BF.MEXISTS", self.key(id), *members))
            if members
            else []
        )

    async def info(self, id: Id, /) -> dict[str, int | float]:
        return info(await self._run("BF.INFO", self.key(id)))

    @staticmethod
    def _flags(response: object, /) -> list[bool]:
        return [bool(value) for value in cast(list[int | bool], response)]
