from collections.abc import Awaitable, Mapping, Sequence
from dataclasses import is_dataclass
from json import dumps, loads
from typing import TYPE_CHECKING, Generic, Protocol, cast

from redis.typing import KeyT

from .._internal._errors._response import receive
from .._internal._store._adapter import json_adapter
from .._internal._store._base import Bound, Id, KeyId, StoreClient, WireValue
from .model import M

if TYPE_CHECKING:
    from pydantic import TypeAdapter


class _JsonCommands(Protocol):
    def get(self, key: KeyT, /, *paths: str) -> Awaitable[object]: ...

    def set(
        self,
        key: KeyT,
        path: str,
        value: object,
        /,
        *,
        nx: bool,
        xx: bool,
    ) -> Awaitable[bool | None]: ...


class Json(Bound, Generic[M]):
    """Native JSON documents. Path results are not root model instances."""

    def __init__(
        self,
        db: StoreClient,
        model: type[M],
        /,
        *,
        ns: str | None = None,
    ) -> None:
        super().__init__(db, ns=model.ns if ns is None else ns)
        if not is_dataclass(model):
            raise TypeError("Use @store.model or @dataclass on a store.Model subclass.")
        self._adapter: TypeAdapter[M] = json_adapter(model)
        self._json = cast(_JsonCommands, db.modules.json())

    async def get(self, id: Id, /) -> M | None:
        value = await self.get_path(id, ".")
        return None if value is None else self._adapter.validate_python(value)

    async def write(
        self,
        id: Id,
        value: M,
        /,
        *,
        nx: bool = False,
        xx: bool = False,
    ) -> bool:
        return await self.write_path(
            id,
            "$",
            self._adapter.dump_python(value, mode="json", round_trip=True),
            nx=nx,
            xx=xx,
        )

    async def get_path(self, id: Id, path: str, /) -> object:
        return await receive(self._json.get(self.key(id), path))

    async def write_path(
        self,
        id: Id,
        path: str,
        value: object,
        /,
        *,
        nx: bool = False,
        xx: bool = False,
    ) -> bool:
        return bool(
            await receive(self._json.set(self.key(id), path, value, nx=nx, xx=xx))
        )

    async def delete_path(self, id: Id, path: str, /) -> int:
        return await self._int("JSON.DEL", self.key(id), path)

    async def get_many(self, ids: Sequence[Id], /) -> list[M | None]:
        result = await self.get_many_path(ids, ".")
        return [
            None if item is None else self._adapter.validate_python(item)
            for item in result
        ]

    async def get_many_path(self, ids: Sequence[Id], path: str, /) -> list[object]:
        return (
            cast(
                list[object],
                await self._run("JSON.MGET", *(self.key(id) for id in ids), path),
            )
            if ids
            else []
        )

    async def write_many(self, values: Mapping[KeyId, M], /) -> bool:
        args = (
            token
            for id, value in values.items()
            for token in (
                self.key(id),
                "$",
                self._adapter.dump_json(value, round_trip=True),
            )
        )
        return not values or bool(await self._run("JSON.MSET", *args))

    async def array_append(
        self, id: Id, path: str, /, *values: object
    ) -> int | list[int | None] | None:
        return cast(
            int | list[int | None] | None,
            await self._run(
                "JSON.ARRAPPEND", self.key(id), path, *(_encode(v) for v in values)
            ),
        )

    async def array_pop(self, id: Id, path: str, index: int = -1, /) -> object:
        raw = await self._run("JSON.ARRPOP", self.key(id), path, index)
        if raw is None or not path.startswith("$"):
            return raw
        # The SDK decodes a scalar reply. JSONPath arrays contain JSON fragments.
        return [
            None if item is None else loads(item)
            for item in cast(list[WireValue | None], raw)
        ]

    async def array_length(self, id: Id, path: str, /) -> int | list[int | None] | None:
        return cast(
            int | list[int | None] | None,
            await self._run("JSON.ARRLEN", self.key(id), path),
        )

    async def object_keys(
        self, id: Id, path: str, /
    ) -> list[WireValue] | list[list[WireValue] | None] | None:
        return cast(
            list[WireValue] | list[list[WireValue] | None] | None,
            await self._run("JSON.OBJKEYS", self.key(id), path),
        )

    async def object_length(
        self, id: Id, path: str, /
    ) -> int | list[int | None] | None:
        return cast(
            int | list[int | None] | None,
            await self._run("JSON.OBJLEN", self.key(id), path),
        )

    async def incr(
        self, id: Id, path: str, amount: float = 1, /
    ) -> list[float | None] | None:
        result = await self._run("JSON.NUMINCRBY", self.key(id), path, amount)
        if isinstance(result, (str, bytes)):
            result = cast(object, loads(result))
        if result is None or isinstance(result, list):
            return cast(list[float | None] | None, result)
        return [cast(float, result)]

    async def toggle(self, id: Id, path: str, /) -> int | list[int | None] | None:
        return cast(
            int | list[int | None] | None,
            await self._run("JSON.TOGGLE", self.key(id), path),
        )


def _encode(value: object, /) -> str:
    return dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
