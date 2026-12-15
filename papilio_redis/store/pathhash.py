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
        key = self.key(id)
        raw = await self._run("PHGETALL", key, path)
        if not raw:
            return None
        return self._decode_record(raw)

    def _decode_record(self, raw: object) -> T:
        mapping = wire_map(raw)
        fields = cast(Fields, mapping)
        return self._decode(fields)

    async def write(
        self,
        id: Id,
        path: WireValue,
        record: T,
        /,
        *,
        condition: Literal["FNX", "FXX"] | None = None,
    ) -> bool:
        stored_fields = self._write_fields(record)
        return await self._write(id, path, stored_fields, condition)

    async def patch(self, id: Id, path: WireValue, /, **fields: object) -> bool:
        changes = self._patch(fields)
        return await self._write(id, path, changes, None)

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
        key = self.key(id)
        size = len(data)
        reply = await self._run(
            "PHSET",
            key,
            path,
            *args,
            "FIELDS",
            size,
            *(token for item in data.items() for token in item),
        )
        return bool(reply)

    async def write_many(self, id: Id, records: Mapping[MemberId, T], /) -> bool:
        if not records:
            return True
        args: list[EncodableT] = [self.key(id)]
        for path, model in records.items():
            data = self._write_fields(model)
            args.extend((path, "FIELDS", len(data)))
            args.extend(token for item in data.items() for token in item)
        reply = await self._run("PHMSET", *args)
        return bool(reply)

    async def read_fields(
        self, id: Id, path: WireValue, /, *fields: WireValue
    ) -> list[WireValue | None]:
        if not fields:
            return []
        key = self.key(id)
        reply = await self._run("PHGET", key, path, *fields)
        return cast(list[WireValue | None], reply)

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
        if not queries:
            return []
        reply = await self._run("PHMGET", *args)
        return cast(list[WireValue | None], reply)

    async def has_path(self, id: Id, path: WireValue, /) -> bool:
        key = self.key(id)
        reply = await self._run("PHPATHEXISTS", key, path)
        return bool(reply)

    async def remove_path(
        self,
        id: Id,
        path: WireValue,
        /,
        *,
        with_subpaths: bool = False,
    ) -> int:
        args = ("WITHSUBPATHS",) if with_subpaths else ()
        key = self.key(id)
        return await self._int("PHPATHDEL", key, path, *args)

    async def unset(self, id: Id, path: WireValue, /, *fields: WireValue) -> int:
        if not fields:
            return 0
        key = self.key(id)
        return await self._int("PHDEL", key, path, *fields)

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
        reply = await self._run("PHPREFIXES", *args)
        rows = cast(list[tuple[WireValue, object]], reply)
        records: list[PathRecord[T]] = []
        for path, raw in rows:
            record = self._decode_record(raw)
            item = PathRecord(path, record)
            records.append(item)
        return records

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
        reply = await self._run("PHPATHSCAN", *args)
        next_cursor, paths = cast(tuple[WireValue, list[WireValue]], reply)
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
        reply = await self._run("PHSCAN", *args)
        next_cursor, fields = cast(tuple[WireValue, object], reply)
        mapping = wire_map(fields)
        return int(next_cursor), cast(Fields, mapping)

    async def count_paths(self, id: Id, /, *, prefix: WireValue | None = None) -> int:
        args = ("PREFIX", prefix) if prefix is not None else ()
        key = self.key(id)
        return await self._int("PHPATHCOUNT", key, *args)
