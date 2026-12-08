from collections.abc import AsyncGenerator, Awaitable
from contextlib import aclosing
from typing import TypeVar

from redis.exceptions import ResponseError

T = TypeVar("T")


class WrongTypeExc(ResponseError):
    """The key holds an incompatible Redis data type."""


class NoGroupExc(ResponseError):
    """The stream or its consumer group does not exist."""


class BusyGroupExc(ResponseError):
    """The stream already has a consumer group with that name."""


class BusyExc(ResponseError):
    """The server returned BUSY while processing another operation."""


_CODES = {
    "WRONGTYPE": WrongTypeExc,
    "NOGROUP": NoGroupExc,
    "BUSYGROUP": BusyGroupExc,
    "BUSY": BusyExc,
}


def translate(error: ResponseError, /) -> ResponseError:
    """Give a known generic server response a specific exception type."""
    code = error.status_code
    if type(error) is not ResponseError or code is None:
        return error
    kind = _CODES.get(code)
    if kind is None:
        return error
    translated = kind(*error.args, status_code=code)
    translated.__cause__ = error
    return translated


async def receive(reply: Awaitable[T], /) -> T:
    """Translate shared errors once the driver finishes the command."""
    try:
        return await reply
    except ResponseError as error:
        translated = translate(error)
        if translated is not error:
            raise translated from error
        raise


async def receive_iter(replies: AsyncGenerator[T, None], /) -> AsyncGenerator[T, None]:
    """Keep the native scan lazy and close it with the outer iterator."""
    try:
        async with aclosing(replies):
            async for reply in replies:
                yield reply
    except ResponseError as error:
        translated = translate(error)
        if translated is not error:
            raise translated from error
        raise
