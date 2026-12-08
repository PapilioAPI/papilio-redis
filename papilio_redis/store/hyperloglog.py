from .._internal._store._base import Bound, Id, WireValue


class HyperLogLog(Bound):
    """Approximate cardinality, without exact membership."""

    async def add(self, id: Id, /, *members: WireValue) -> bool:
        return bool(await self._db.pfadd(self.key(id), *members)) if members else False

    async def estimate(self, id: Id, /, *others: Id) -> int:
        return await self._db.pfcount(self.key(id), *(self.key(k) for k in others))

    async def merge_to(self, destination: Id, source: Id, /, *others: Id) -> bool:
        return await self._db.pfmerge(
            self.key(destination), self.key(source), *(self.key(k) for k in others)
        )
