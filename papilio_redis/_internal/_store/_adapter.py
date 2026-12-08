from __future__ import annotations

from typing import TYPE_CHECKING, TypeVar

if TYPE_CHECKING:
    from pydantic import TypeAdapter

T = TypeVar("T")


def json_adapter(model: type[T], /) -> TypeAdapter[T]:
    """Prepare a JSON schema only for stores that explicitly need it."""
    try:
        from pydantic import TypeAdapter
    except ModuleNotFoundError as error:
        if error.name != "pydantic":
            raise
        raise ModuleNotFoundError(
            "Install papilio-redis[models] to use typed JSON.",
            name=error.name,
        ) from error
    return TypeAdapter(model)
