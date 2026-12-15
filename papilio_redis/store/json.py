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
        commands = db.modules.json()
        self._json = cast(_JsonCommands, commands)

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
        payload = self._adapter.dump_python(value, mode="json", round_trip=True)
        return await self.write_path(id, "$", payload, nx=nx, xx=xx)

    async def get_path(self, id: Id, path: str, /) -> object:
        key = self.key(id)
        command = self._json.get(key, path)
        return await receive(command)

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
        key = self.key(id)
        command = self._json.set(key, path, value, nx=nx, xx=xx)
        reply = await receive(command)
        return bool(reply)

    async def delete_path(self, id: Id, path: str, /) -> int:
        key = self.key(id)
        return await self._int("JSON.DEL", key, path)

    async def get_many(self, ids: Sequence[Id], /) -> list[M | None]:
        result = await self.get_many_path(ids, ".")
        return [
            None if item is None else self._adapter.validate_python(item)
            for item in result
        ]

    async def get_many_path(self, ids: Sequence[Id], path: str, /) -> list[object]:
        if not ids:
            return []
        reply = await self._run("JSON.MGET", *(self.key(id) for id in ids), path)
        return cast(list[object], reply)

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
        if not values:
            return True
        reply = await self._run("JSON.MSET", *args)
        return bool(reply)

    async def array_append(
        self, id: Id, path: str, /, *values: object
    ) -> int | list[int | None] | None:
        key = self.key(id)
        reply = await self._run(
            "JSON.ARRAPPEND", key, path, *(_encode(v) for v in values)
        )
        return cast(int | list[int | None] | None, reply)

    async def array_pop(self, id: Id, path: str, index: int = -1, /) -> object:
        key = self.key(id)
        raw = await self._run("JSON.ARRPOP", key, path, index)
        if raw is None or not path.startswith("$"):
            return raw
        # The SDK decodes a scalar reply. JSONPath arrays contain JSON fragments.
        return [
            None if item is None else loads(item)
            for item in cast(list[WireValue | None], raw)
        ]

    async def array_length(self, id: Id, path: str, /) -> int | list[int | None] | None:
        key = self.key(id)
        reply = await self._run("JSON.ARRLEN", key, path)
        return cast(int | list[int | None] | None, reply)

    async def object_keys(
        self, id: Id, path: str, /
    ) -> list[WireValue] | list[list[WireValue] | None] | None:
        key = self.key(id)
        reply = await self._run("JSON.OBJKEYS", key, path)
        return cast(list[WireValue] | list[list[WireValue] | None] | None, reply)

    async def object_length(
        self, id: Id, path: str, /
    ) -> int | list[int | None] | None:
        key = self.key(id)
        reply = await self._run("JSON.OBJLEN", key, path)
        return cast(int | list[int | None] | None, reply)

    async def incr(
        self, id: Id, path: str, amount: float = 1, /
    ) -> list[float | None] | None:
        key = self.key(id)
        result = await self._run("JSON.NUMINCRBY", key, path, amount)
        if isinstance(result, (str, bytes)):
            data = loads(result)
            result = cast(object, data)
        if result is None or isinstance(result, list):
            return cast(list[float | None] | None, result)
        return [cast(float, result)]

    async def toggle(self, id: Id, path: str, /) -> int | list[int | None] | None:
        key = self.key(id)
        reply = await self._run("JSON.TOGGLE", key, path)
        return cast(int | list[int | None] | None, reply)


def _encode(value: object, /) -> str:
    return dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
