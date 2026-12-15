from typing import cast

from redis.typing import EncodableT

from .._internal._store._base import Bound, Id, WireValue
from .._internal._store._reply import info


class Cuckoo(Bound):
    """Approximate membership with removal of known insertions."""

    async def reserve(
        self,
        id: Id,
        capacity: int,
        /,
        *,
        bucket_size: int | None = None,
        max_iterations: int | None = None,
        expansion: int | None = None,
    ) -> bool:
        args: list[EncodableT] = []
        for option, value in (
            ("BUCKETSIZE", bucket_size),
            ("MAXITERATIONS", max_iterations),
            ("EXPANSION", expansion),
        ):
            if value is not None:
                args.extend((option, value))
        key = self.key(id)
        reply = await self._run("CF.RESERVE", key, capacity, *args)
        return bool(reply)

    async def add(self, id: Id, member: WireValue, /, *, nx: bool = False) -> bool:
        key = self.key(id)
        reply = await self._run("CF.ADDNX" if nx else "CF.ADD", key, member)
        return bool(reply)

    async def insert(
        self,
        id: Id,
        /,
        *members: WireValue,
        nx: bool = False,
        capacity: int | None = None,
        no_create: bool = False,
    ) -> list[int]:
        if not members:
            return []
        options: list[EncodableT] = []
        if capacity is not None:
            options.extend(("CAPACITY", capacity))
        if no_create:
            options.append("NOCREATE")
        key = self.key(id)
        reply = await self._run(
            "CF.INSERTNX" if nx else "CF.INSERT", key, *options, "ITEMS", *members
        )
        return cast(list[int], reply)

    async def contains(self, id: Id, member: WireValue, /) -> bool:
        key = self.key(id)
        reply = await self._run("CF.EXISTS", key, member)
        return bool(reply)

    async def contains_many(self, id: Id, /, *members: WireValue) -> list[bool]:
        if not members:
            return []
        key = self.key(id)
        reply = await self._run("CF.MEXISTS", key, *members)
        results = cast(list[int], reply)
        return [bool(value) for value in results]

    async def count(self, id: Id, member: WireValue, /) -> int:
        key = self.key(id)
        return await self._int("CF.COUNT", key, member)

    async def remove(self, id: Id, member: WireValue, /) -> bool:
        """Only remove a known insertion, not a merely probable match."""
        key = self.key(id)
        reply = await self._run("CF.DEL", key, member)
        return bool(reply)

    async def info(self, id: Id, /) -> dict[str, int | float]:
        key = self.key(id)
        reply = await self._run("CF.INFO", key)
        return info(reply)
