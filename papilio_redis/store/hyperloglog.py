from .._internal._store._base import Bound, Id, WireValue


class HyperLogLog(Bound):
    """Approximate cardinality, without exact membership."""

    async def add(self, id: Id, /, *members: WireValue) -> bool:
        if not members:
            return False
        key = self.key(id)
        reply = await self._db.pfadd(key, *members)
        return bool(reply)

    async def estimate(self, id: Id, /, *others: Id) -> int:
        key = self.key(id)
        return await self._db.pfcount(key, *(self.key(k) for k in others))

    async def merge_to(self, destination: Id, source: Id, /, *others: Id) -> bool:
        destination_key = self.key(destination)
        source_key = self.key(source)
        return await self._db.pfmerge(
            destination_key, source_key, *(self.key(k) for k in others)
        )
