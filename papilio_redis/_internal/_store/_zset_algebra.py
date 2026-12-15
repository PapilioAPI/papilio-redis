from collections.abc import Sequence
from typing import Generic, Literal, NamedTuple, cast

from redis.typing import EncodableT

from .._errors._response import receive
from ._base import Id, WireValue
from ._values import T, Values

Operation = Literal["union", "intersection", "difference"]
Aggregate = Literal["SUM", "MIN", "MAX"]
Score = float | WireValue


class Scored(NamedTuple, Generic[T]):
    member: T
    score: float


class SortedSetAlgebra(Values[T]):
    """Sorted-set combinations and their scored result decoding."""

    def _scored(self, result: object, /) -> list[Scored[T]]:
        items: list[Scored[T]] = []
        for member, score in cast(list[tuple[WireValue, Score]], result):
            decoded = self._decode(member)
            weight = float(score)
            item = Scored(decoded, weight)
            items.append(item)
        return items

    async def combine(
        self,
        source: Id,
        /,
        *others: Id,
        operation: Operation,
        weights: Sequence[float] | None = None,
        aggregate: Aggregate | None = None,
    ) -> list[T]:
        cmd, args = self._combine(operation, source, others, weights, aggregate)
        reply = await self._run(cmd, *args)
        return self._values(reply)

    async def combine_with_scores(
        self,
        source: Id,
        /,
        *others: Id,
        operation: Operation,
        weights: Sequence[float] | None = None,
        aggregate: Aggregate | None = None,
    ) -> list[Scored[T]]:
        cmd, args = self._combine(operation, source, others, weights, aggregate)
        command = self._native_command(cmd, *args, "WITHSCORES", withscores=True)
        reply = await receive(command)
        return self._scored(reply)

    async def combine_to(
        self,
        destination: Id,
        source: Id,
        /,
        *others: Id,
        operation: Operation,
        weights: Sequence[float] | None = None,
        aggregate: Aggregate | None = None,
    ) -> int:
        cmd, args = self._combine(operation, source, others, weights, aggregate)
        destination_key = self.key(destination)
        return await self._int(f"{cmd}STORE", destination_key, *args)

    def _combine(
        self,
        operation: str,
        source: Id,
        others: tuple[Id, ...],
        weights: Sequence[float] | None,
        aggregate: str | None,
    ) -> tuple[str, list[EncodableT]]:
        cmd = {"union": "ZUNION", "intersection": "ZINTER", "difference": "ZDIFF"}[
            operation
        ]
        args: list[EncodableT] = [
            1 + len(others),
            self.key(source),
            *(self.key(k) for k in others),
        ]
        if weights is not None:
            if operation == "difference" or len(weights) != 1 + len(others):
                raise ValueError(
                    "Weights require one entry per union or intersection source."
                )
            args.extend(("WEIGHTS", *weights))
        if aggregate is not None:
            if operation == "difference":
                raise ValueError("Difference does not support aggregation.")
            args.extend(("AGGREGATE", aggregate))
        return cmd, args
