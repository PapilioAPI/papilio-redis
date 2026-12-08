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
        return bool(await self._run("CF.RESERVE", self.key(id), capacity, *args))

    async def add(self, id: Id, member: WireValue, /, *, nx: bool = False) -> bool:
        return bool(
            await self._run("CF.ADDNX" if nx else "CF.ADD", self.key(id), member)
        )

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
        return cast(
            list[int],
            await self._run(
                "CF.INSERTNX" if nx else "CF.INSERT",
                self.key(id),
                *options,
                "ITEMS",
                *members,
            ),
        )

    async def contains(self, id: Id, member: WireValue, /) -> bool:
        return bool(await self._run("CF.EXISTS", self.key(id), member))

    async def contains_many(self, id: Id, /, *members: WireValue) -> list[bool]:
        return (
            [
                bool(v)
                for v in cast(
                    list[int], await self._run("CF.MEXISTS", self.key(id), *members)
                )
            ]
            if members
            else []
        )

    async def count(self, id: Id, member: WireValue, /) -> int:
        return await self._int("CF.COUNT", self.key(id), member)

    async def remove(self, id: Id, member: WireValue, /) -> bool:
        """Only remove a known insertion, not a merely probable match."""
        return bool(await self._run("CF.DEL", self.key(id), member))

    async def info(self, id: Id, /) -> dict[str, int | float]:
        return info(await self._run("CF.INFO", self.key(id)))
