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
        key = self.key(id)
        encoded_member = self._encode(member)
        return await self._db.geoadd(
            key, *point, encoded_member, nx=nx, xx=xx, ch=changed
        )

    async def positions(self, id: Id, /, *members: T) -> list[GeoPoint | None]:
        if not members:
            return []
        key = self.key(id)
        reply = await self._run("GEOPOS", key, *(self._encode(m) for m in members))
        rows = cast(list[tuple[float, float] | None], reply)
        return [GeoPoint(*row) if row is not None else None for row in rows]

    async def distance(
        self, id: Id, first: T, second: T, /, *, unit: Unit = "m"
    ) -> float | None:
        key = self.key(id)
        encoded_first = self._encode(first)
        encoded_second = self._encode(second)
        value = await self._run("GEODIST", key, encoded_first, encoded_second, unit)
        if value is None:
            return None
        distance = cast(float | WireValue, value)
        return float(distance)

    async def hashes(self, id: Id, /, *members: T) -> list[WireValue | None]:
        if not members:
            return []
        key = self.key(id)
        reply = await self._run("GEOHASH", key, *(self._encode(m) for m in members))
        return cast(list[WireValue | None], reply)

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
        if with_distance:
            args.append("WITHDIST")
        if with_point:
            args.append("WITHCOORD")
        key = self.key(id)
        reply = await self._run("GEOSEARCH", key, *args)
        if not with_distance and not with_point:
            return [GeoHit(member) for member in self._values(reply)]
        rows = cast(list[list[object]], reply)
        result: list[GeoHit[T]] = []
        for member, *extra in rows:
            distance = None
            if with_distance:
                raw_distance = cast(float | WireValue, extra[0])
                distance = float(raw_distance)
            point = None
            if with_point:
                lon, lat = cast(list[float | WireValue], extra[-1])
                longitude = float(lon)
                latitude = float(lat)
                point = GeoPoint(longitude, latitude)
            raw = cast(WireValue, member)
            decoded = self._decode(raw)
            hit = GeoHit(decoded, distance, point)
            result.append(hit)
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
        destination_key = self.key(destination)
        source_key = self.key(source)
        return await self._int("GEOSEARCHSTORE", destination_key, source_key, *args)
