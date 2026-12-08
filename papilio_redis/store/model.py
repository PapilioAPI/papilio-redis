from dataclasses import dataclass
from typing import ClassVar, TypeVar, dataclass_transform


class Model:
    """Optional namespace for an explicitly bound record model."""

    __slots__ = ()
    ns: ClassVar[str] = ""


M = TypeVar("M", bound=Model)


@dataclass_transform()
def model(cls: type[M], /) -> type[M]:
    """Make a standard slotted dataclass."""
    return dataclass(cls, slots=True)
