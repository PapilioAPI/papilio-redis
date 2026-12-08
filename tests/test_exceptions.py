from asyncio import CancelledError, run
from collections.abc import AsyncGenerator
from contextlib import aclosing
from os import getenv
from typing import Literal
from uuid import uuid4

import pytest
from redis import exceptions as native
from redis.asyncio import Redis, sentinel
from redis.typing import KeyT

from papilio_redis import Client
from papilio_redis import exceptions as exc


def test_native_exception_exports_preserve_identity() -> None:
    for name, value in vars(native).items():
        if isinstance(value, type) and issubclass(value, Exception):
            assert name in exc.__all__
            assert getattr(exc, name) is value
    assert exc.ExceptionType is native.ExceptionType
    assert exc.MasterNotFoundError is sentinel.MasterNotFoundError
    assert exc.SlaveNotFoundError is sentinel.SlaveNotFoundError


@pytest.mark.parametrize(
    ("code", "kind"),
    [
        ("WRONGTYPE", exc.WrongTypeExc),
        ("NOGROUP", exc.NoGroupExc),
        ("BUSYGROUP", exc.BusyGroupExc),
        ("BUSY", exc.BusyExc),
    ],
)
def test_only_known_generic_responses_are_translated(
    code: str, kind: type[exc.ResponseError]
) -> None:
    original = exc.ResponseError("Server message", status_code=code)
    converted = exc.translate(original)

    assert isinstance(converted, kind)
    assert converted.status_code == code
    assert converted.args == original.args
    assert converted.__cause__ is original
    assert exc.translate(converted) is converted


@pytest.mark.parametrize("code", ["ERR", "CUSTOM", "SEARCH_INDEX_NOT_FOUND", None])
def test_generic_and_module_responses_are_unchanged(code: str | None) -> None:
    original = exc.ResponseError("Server message", status_code=code)
    assert exc.translate(original) is original


@pytest.mark.parametrize(
    "original",
    [
        exc.NoScriptError("Missing", status_code="NOSCRIPT"),
        exc.ResponseError("Module error", status_code="CUSTOM"),
        exc.AuthenticationError("Bad credentials", status_code="WRONGPASS"),
        exc.TimeoutError("Timed out"),
        exc.WatchError("Key changed"),
        exc.SlotNotCoveredError("No node for slot"),
        ValueError("Invalid application input"),
        CancelledError(),
    ],
)
def test_other_errors_are_unchanged(
    original: BaseException, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def broken_get(_db: Redis, _key: KeyT) -> bytes | None:
        raise original

    monkeypatch.setattr(Redis, "get", broken_get)

    async def request() -> None:
        async with Client.from_url("redis://localhost") as db:
            with pytest.raises(type(original)) as caught:
                await db.get("key")
        assert caught.value is original

    run(request())


def test_scan_iteration_translates_errors_and_closes_native_scan(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original = exc.ResponseError("Server busy", status_code="BUSY")
    closed = 0

    async def scan(
        _db: Redis, *_args: object, **_kwargs: object
    ) -> AsyncGenerator[bytes, None]:
        nonlocal closed
        try:
            yield b"first"
            raise original
        finally:
            closed += 1

    monkeypatch.setattr(Redis, "scan_iter", scan)

    async def request() -> None:
        async with Client.from_url("redis://localhost") as db:
            with pytest.raises(exc.BusyExc) as caught:
                _keys = [key async for key in db.scan_iter()]
            assert caught.value.__cause__ is original
            assert closed == 1

            async with aclosing(db.scan_iter()) as keys:
                assert await anext(keys) == b"first"
            assert closed == 2

    run(request())


def test_native_cluster_routing_data_is_preserved() -> None:
    error = exc.MovedError("3999 127.0.0.1:6380", status_code="MOVED")
    assert exc.translate(error) is error
    assert error.slot_id == 3999
    assert vars(error)["node_addr"] == ("127.0.0.1", 6380)


@pytest.mark.parametrize("protocol", [2, 3])
def test_errors_on_redis_or_valkey(protocol: Literal[2, 3]) -> None:
    url = getenv("PAPILIO_TEST_REDIS_URL")
    if not url:
        pytest.skip("Set PAPILIO_TEST_REDIS_URL to run against Redis or Valkey.")
    run(_exercise_errors(url, protocol))


async def _exercise_errors(url: str, protocol: Literal[2, 3]) -> None:
    key = f"papilio-test:{uuid4().hex}"
    stream = f"{key}:stream"
    async with Client.from_url(url, protocol=protocol) as db:
        try:
            await db.hset(key, {"field": 1})
            with pytest.raises(exc.ResponseError) as native_error:
                await db.native.get(key)
            assert type(native_error.value) is exc.ResponseError
            assert native_error.value.status_code == "WRONGTYPE"

            with pytest.raises(exc.WrongTypeExc) as wrong_type:
                await db.get(key)
            assert wrong_type.value.status_code == "WRONGTYPE"
            assert str(wrong_type.value) == str(native_error.value)
            assert type(wrong_type.value.__cause__) is exc.ResponseError

            with pytest.raises(exc.WrongTypeExc):
                await db.execute("GET", key)

            with pytest.raises(exc.BusyExc) as busy:
                await db.eval("return redis.error_reply('BUSY test reply')")
            assert busy.value.status_code == "BUSY"

            with pytest.raises(exc.NoGroupExc) as missing:
                await db.xreadgroup("workers", "one", {stream: ">"})
            assert missing.value.status_code == "NOGROUP"

            assert await db.xgroup_create(stream, "workers", mkstream=True)
            with pytest.raises(exc.BusyGroupExc) as duplicate:
                await db.xgroup_create(stream, "workers")
            assert duplicate.value.status_code == "BUSYGROUP"

            async with db.pipeline() as pipeline:
                pipeline.get(key)
                pipeline.type(key)
                failed, succeeded = await pipeline.execute(raise_on_error=False)
                assert isinstance(failed, exc.ResponseError)
                converted = exc.translate(failed)
                assert isinstance(converted, exc.WrongTypeExc)
                assert converted.__cause__ is failed
                assert succeeded == b"hash"

            async with db.pipeline() as pipeline:
                pipeline.get(key)
                with pytest.raises(exc.ResponseError) as pipeline_error:
                    await pipeline.execute()
                assert type(pipeline_error.value) is exc.ResponseError

            with pytest.raises(exc.NoScriptError) as uncached:
                await db.evalsha("0" * 40)
            assert uncached.value.status_code == "NOSCRIPT"
            script = db.script("return redis.call('TYPE', KEYS[1]).ok")
            assert await script(keys=[key]) == b"hash"

            failing_script = db.script("return redis.call('GET', KEYS[1])")
            with pytest.raises(exc.WrongTypeExc):
                await failing_script(keys=[key])
        finally:
            await db.delete(key, stream)
