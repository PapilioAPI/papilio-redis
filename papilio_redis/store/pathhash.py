from collections.abc import Mapping, Sequence
from typing import Generic, Literal, NamedTuple, cast

from redis.typing import EncodableT, FieldT

from .._internal._store._base import Id, MemberId, WireValue
from .._internal._store._records import Fields, Records, T
from .._internal._store._reply import wire_map


class PathRecord(NamedTuple, Generic[T]):
    path: WireValue
    record: T


class PathHash(Records[T]):
    """Valkey 9.2 path records and native prefix lookups."""

    async def get(self, id: Id, path: WireValue, /) -> T | None:
        raw = await self._run("PHGETALL", self.key(id), path)
        return self._decode(cast(Fields, wire_map(raw))) if raw else None

    async def write(
        self,
        id: Id,
        path: WireValue,
        record: T,
        /,
        *,
        condition: Literal["FNX", "FXX"] | None = None,
    ) -> bool:
        return await self._write(id, path, self._write_fields(record), condition)

    async def patch(self, id: Id, path: WireValue, /, **fields: object) -> bool:
        return await self._write(id, path, self._patch(fields), None)

    async def _write(
        self,
        id: Id,
        path: WireValue,
        data: Mapping[FieldT, EncodableT],
        condition: Literal["FNX", "FXX"] | None,
        /,
    ) -> bool:
        if not data:
            raise ValueError("A write requires at least one stored field.")
        args = (condition,) if condition else ()
        return bool(
            await self._run(
                "PHSET",
                self.key(id),
                path,
                *args,
                "FIELDS",
                len(data),
                *(token for item in data.items() for token in item),
            )
        )

    async def write_many(self, id: Id, records: Mapping[MemberId, T], /) -> bool:
        if not records:
            return True
        args: list[EncodableT] = [self.key(id)]
        for path, model in records.items():
            data = self._write_fields(model)
            args.extend((path, "FIELDS", len(data)))
            args.extend(token for item in data.items() for token in item)
        return bool(await self._run("PHMSET", *args))

    async def read_fields(
        self, id: Id, path: WireValue, /, *fields: WireValue
    ) -> list[WireValue | None]:
        return (
            cast(
                list[WireValue | None],
                await self._run("PHGET", self.key(id), path, *fields),
            )
            if fields
            else []
        )

    async def read_many_fields(
        self,
        id: Id,
        queries: Sequence[tuple[WireValue, Sequence[WireValue]]],
        /,
    ) -> list[WireValue | None]:
        args: list[EncodableT] = [self.key(id)]
        for path, fields in queries:
            if not fields:
                raise ValueError("Provide at least one field per path.")
            args.extend((path, "FIELDS", len(fields), *fields))
        return (
            cast(list[WireValue | None], await self._run("PHMGET", *args))
            if queries
            else []
        )

    async def has_path(self, id: Id, path: WireValue, /) -> bool:
        return bool(await self._run("PHPATHEXISTS", self.key(id), path))

    async def remove_path(
        self,
        id: Id,
        path: WireValue,
        /,
        *,
        with_subpaths: bool = False,
    ) -> int:
        args = ("WITHSUBPATHS",) if with_subpaths else ()
        return await self._int("PHPATHDEL", self.key(id), path, *args)

    async def unset(self, id: Id, path: WireValue, /, *fields: WireValue) -> int:
        return await self._int("PHDEL", self.key(id), path, *fields) if fields else 0

    async def prefixes(
        self,
        id: Id,
        query: WireValue,
        /,
        *,
        count: int | None = None,
        max_path_length: int | None = None,
        exclude_self: bool = False,
    ) -> list[PathRecord[T]]:
        args: list[EncodableT] = [self.key(id), query, "WITHVALUES"]
        if count is not None:
            args.extend(("COUNT", count))
        if max_path_length is not None:
            args.extend(("MAXPATHLEN", max_path_length))
        if exclude_self:
            args.append("EXCLUDESELF")
        rows = cast(
            list[tuple[WireValue, object]], await self._run("PHPREFIXES", *args)
        )
        return [
            PathRecord(path, self._decode(cast(Fields, wire_map(raw))))
            for path, raw in rows
        ]

    async def scan_paths(
        self,
        id: Id,
        cursor: WireValue | int = 0,
        /,
        *,
        prefix: WireValue | None = None,
        count: int | None = None,
    ) -> tuple[WireValue, list[WireValue]]:
        args: list[EncodableT] = [self.key(id), cursor]
        if prefix is not None:
            args.extend(("PREFIX", prefix))
        if count is not None:
            args.extend(("COUNT", count))
        next_cursor, paths = cast(
            tuple[WireValue, list[WireValue]], await self._run("PHPATHSCAN", *args)
        )
        return next_cursor, paths

    async def scan_fields(
        self,
        id: Id,
        path: WireValue,
        cursor: int = 0,
        /,
        *,
        match: WireValue | None = None,
        count: int | None = None,
    ) -> tuple[int, Fields]:
        args: list[EncodableT] = [self.key(id), path, cursor]
        if match is not None:
            args.extend(("MATCH", match))
        if count is not None:
            args.extend(("COUNT", count))
        next_cursor, fields = cast(
            tuple[WireValue, object], await self._run("PHSCAN", *args)
        )
        return int(next_cursor), cast(Fields, wire_map(fields))

    async def count_paths(self, id: Id, /, *, prefix: WireValue | None = None) -> int:
        args = ("PREFIX", prefix) if prefix is not None else ()
        return await self._int("PHPATHCOUNT", self.key(id), *args)
