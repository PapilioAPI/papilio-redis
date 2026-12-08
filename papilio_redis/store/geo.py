from typing import Generic, Literal, NamedTuple, cast

from redis.typing import EncodableT

from .._internal._store._base import Id, WireValue
from .._internal._store._values import T, ValueClient, Values

Unit = Literal["m", "km", "mi", "ft"]


class GeoPoint(NamedTuple):
    longitude: float
    latitude: float


class Radius(NamedTuple):
    size: float


class Box(NamedTuple):
    width: float
    height: float


class GeoHit(NamedTuple, Generic[T]):
    member: T
    distance: float | None = None
    point: GeoPoint | None = None


class Geo(Values[T]):
    """Coordinates indexed by stable native member IDs."""

    def __init__(self, db: ValueClient[T], /, *, ns: str) -> None:
        super().__init__(db, ns=ns)

    async def add(
        self,
        id: Id,
        member: T,
        point: GeoPoint,
        /,
        *,
        nx: bool = False,
        xx: bool = False,
        changed: bool = False,
    ) -> int:
        return await self._db.geoadd(
            self.key(id), *point, self._encode(member), nx=nx, xx=xx, ch=changed
        )

    async def positions(self, id: Id, /, *members: T) -> list[GeoPoint | None]:
        if not members:
            return []
        rows = cast(
            list[tuple[float, float] | None],
            await self._run(
                "GEOPOS", self.key(id), *(self._encode(m) for m in members)
            ),
        )
        return [GeoPoint(*row) if row is not None else None for row in rows]

    async def distance(
        self, id: Id, first: T, second: T, /, *, unit: Unit = "m"
    ) -> float | None:
        value = await self._run(
            "GEODIST", self.key(id), self._encode(first), self._encode(second), unit
        )
        return None if value is None else float(cast(float | WireValue, value))

    async def hashes(self, id: Id, /, *members: T) -> list[WireValue | None]:
        return (
            cast(
                list[WireValue | None],
                await self._run(
                    "GEOHASH", self.key(id), *(self._encode(m) for m in members)
                ),
            )
            if members
            else []
        )

    def _area(
        self,
        center: GeoPoint | T,
        area: Radius | Box,
        unit: Unit,
        sort: Literal["ASC", "DESC"] | None,
        count: int | None,
        any_match: bool,
    ) -> list[EncodableT]:
        args: list[EncodableT] = (
            ["FROMLONLAT", *center]
            if isinstance(center, GeoPoint)
            else ["FROMMEMBER", self._encode(center)]
        )
        args.extend(
            ("BYRADIUS", area.size, unit)
            if isinstance(area, Radius)
            else ("BYBOX", *area, unit)
        )
        if sort is not None:
            args.append(sort)
        if count is not None:
            args.extend(("COUNT", count))
            if any_match:
                args.append("ANY")
        elif any_match:
            raise ValueError("any_match requires count.")
        return args

    async def search(
        self,
        id: Id,
        center: GeoPoint | T,
        area: Radius | Box,
        /,
        *,
        unit: Unit = "m",
        sort: Literal["ASC", "DESC"] | None = None,
        count: int | None = None,
        any_match: bool = False,
        with_distance: bool = False,
        with_point: bool = False,
    ) -> list[GeoHit[T]]:
        args = self._area(center, area, unit, sort, count, any_match)
        if not with_distance and not with_point:
            return [
                GeoHit(m)
                for m in self._values(await self._run("GEOSEARCH", self.key(id), *args))
            ]
        if with_distance:
            args.append("WITHDIST")
        if with_point:
            args.append("WITHCOORD")
        rows = cast(
            list[list[object]], await self._run("GEOSEARCH", self.key(id), *args)
        )
        result: list[GeoHit[T]] = []
        for member, *extra in rows:
            distance = (
                float(cast(float | WireValue, extra[0])) if with_distance else None
            )
            point = None
            if with_point:
                lon, lat = cast(list[float | WireValue], extra[-1])
                point = GeoPoint(float(lon), float(lat))
            result.append(
                GeoHit(self._decode(cast(WireValue, member)), distance, point)
            )
        return result

    async def search_to(
        self,
        destination: Id,
        source: Id,
        center: GeoPoint | T,
        area: Radius | Box,
        /,
        *,
        unit: Unit = "m",
        sort: Literal["ASC", "DESC"] | None = None,
        count: int | None = None,
        any_match: bool = False,
        store_distance: bool = False,
    ) -> int:
        args = self._area(center, area, unit, sort, count, any_match)
        if store_distance:
            args.append("STOREDIST")
        return await self._int(
            "GEOSEARCHSTORE", self.key(destination), self.key(source), *args
        )
