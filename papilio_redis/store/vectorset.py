from collections.abc import Mapping, Sequence
from json import dumps
from typing import Literal, NamedTuple, cast

from redis.typing import EncodableT

from .._internal._store._base import Bound, Id, WireValue
from .._internal._store._vector_reply import VectorHit, attributes, matches


class VectorMember(NamedTuple):
    id: WireValue


class VectorSet(Bound):
    """Redis native vector sets. Bytes used as vectors are packed FP32."""

    async def add(
        self,
        id: Id,
        member: WireValue,
        vector: Sequence[float] | bytes,
        /,
        *,
        attributes: Mapping[str, object] | None = None,
        quantization: Literal["NOQUANT", "BIN", "Q8"] | None = None,
        reduce_dim: int | None = None,
        cas: bool = False,
        ef: int | None = None,
        links: int | None = None,
    ) -> bool:
        args: list[EncodableT] = []
        if reduce_dim is not None:
            args.extend(("REDUCE", reduce_dim))
        args.extend((*_vector(vector), member))
        if cas:
            args.append("CAS")
        if quantization is not None:
            args.append(quantization)
        if ef is not None:
            args.extend(("EF", ef))
        if attributes is not None:
            args.extend(("SETATTR", _attributes(attributes)))
        if links is not None:
            args.extend(("M", links))
        key = self.key(id)
        reply = await self._run("VADD", key, *args)
        return bool(reply)

    async def get(self, id: Id, member: WireValue, /) -> list[float] | None:
        key = self.key(id)
        raw = await self._run("VEMB", key, member)
        return (
            None
            if raw is None
            else [float(value) for value in cast(list[WireValue | float], raw)]
        )

    async def get_attributes(
        self, id: Id, member: WireValue, /
    ) -> dict[str, object] | None:
        key = self.key(id)
        reply = await self._run("VGETATTR", key, member)
        return attributes(reply)

    async def write_attributes(
        self, id: Id, member: WireValue, value: Mapping[str, object] | None, /
    ) -> bool:
        key = self.key(id)
        reply = await self._run(
            "VSETATTR", key, member, "" if value is None else _attributes(value)
        )
        return bool(reply)

    async def remove(self, id: Id, member: WireValue, /) -> bool:
        key = self.key(id)
        reply = await self._run("VREM", key, member)
        return bool(reply)

    async def count(self, id: Id, /) -> int:
        key = self.key(id)
        return await self._int("VCARD", key)

    async def dimension(self, id: Id, /) -> int:
        key = self.key(id)
        return await self._int("VDIM", key)

    async def similar(
        self,
        id: Id,
        query: Sequence[float] | bytes | VectorMember,
        /,
        *,
        count: int | None = None,
        with_attributes: bool = False,
        filter: str | None = None,
        filter_ef: int | None = None,
        ef: int | None = None,
        epsilon: float | None = None,
        exact: bool = False,
        no_thread: bool = False,
    ) -> list[VectorHit]:
        args: list[EncodableT] = (
            ["ELE", query.id] if isinstance(query, VectorMember) else _vector(query)
        )
        args.append("WITHSCORES")
        if with_attributes:
            args.append("WITHATTRIBS")
        for option, value in (
            ("COUNT", count),
            ("FILTER", filter),
            ("FILTER-EF", filter_ef),
            ("EF", ef),
            ("EPSILON", epsilon),
        ):
            if value is not None:
                args.extend((option, value))
        if exact:
            args.append("TRUTH")
        if no_thread:
            args.append("NOTHREAD")
        key = self.key(id)
        raw = await self._run("VSIM", key, *args)
        return matches(raw, with_attributes=with_attributes) if raw else []


def _vector(value: Sequence[float] | bytes) -> list[EncodableT]:
    return (
        ["FP32", value] if isinstance(value, bytes) else ["VALUES", len(value), *value]
    )


def _attributes(value: Mapping[str, object]) -> str:
    mapping = dict(value)
    return dumps(mapping, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
