from hashlib import sha1
from importlib.resources import files

from papilio_redis.exceptions import NoScriptError

from ._shared import AlgoClient


class Script:
    def __init__(self, filename: str) -> None:
        self._source = (
            files("papilio_redis._internal._lua").joinpath(filename).read_bytes()
        )
        self._sha = sha1(self._source, usedforsecurity=False).hexdigest()

    async def run(
        self, db: AlgoClient, key: str, args: tuple[int | str | bytes, ...], /
    ) -> object:
        keys = (key,)
        try:
            return await db.evalsha(self._sha, keys=keys, args=args)
        except NoScriptError:
            return await db.eval(self._source, keys=keys, args=args)
