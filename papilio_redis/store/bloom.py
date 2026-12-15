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
        key = self.key(id)
        reply = await self._run("BF.RESERVE", key, error_rate, capacity, *args)
        return bool(reply)

    async def add(self, id: Id, member: WireValue, /) -> bool:
        key = self.key(id)
        reply = await self._run("BF.ADD", key, member)
        return bool(reply)

    async def add_many(self, id: Id, /, *members: WireValue) -> list[bool]:
        if not members:
            return []
        key = self.key(id)
        reply = await self._run("BF.MADD", key, *members)
        return self._flags(reply)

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
        key = self.key(id)
        reply = await self._run("BF.INSERT", key, *args, "ITEMS", *members)
        return self._flags(reply)

    async def contains(self, id: Id, member: WireValue, /) -> bool:
        key = self.key(id)
        reply = await self._run("BF.EXISTS", key, member)
        return bool(reply)

    async def contains_many(self, id: Id, /, *members: WireValue) -> list[bool]:
        if not members:
            return []
        key = self.key(id)
        reply = await self._run("BF.MEXISTS", key, *members)
        return self._flags(reply)

    async def info(self, id: Id, /) -> dict[str, int | float]:
        key = self.key(id)
        reply = await self._run("BF.INFO", key)
        return info(reply)

    @staticmethod
    def _flags(response: object, /) -> list[bool]:
        return [bool(value) for value in cast(list[int | bool], response)]
