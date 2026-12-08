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
        return [
            Scored(self._decode(member), float(score))
            for member, score in cast(list[tuple[WireValue, Score]], result)
        ]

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
        return self._values(await self._run(cmd, *args))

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
        return self._scored(
            await receive(
                self._native_command(cmd, *args, "WITHSCORES", withscores=True)
            )
        )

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
        return await self._int(f"{cmd}STORE", self.key(destination), *args)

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
