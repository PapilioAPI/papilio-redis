from asyncio import run
from os import getenv
from typing import Literal, cast
from uuid import uuid4

import pytest

from papilio_redis import Client, store
from papilio_redis.exceptions import ResponseError


def _url(capability: str) -> str:
    url = getenv("PAPILIO_TEST_REDIS_URL")
    enabled = getenv("PAPILIO_TEST_STORE_CAPABILITIES", "").split(",")
    if not url or capability not in enabled:
        pytest.skip(f"This test requires a server with {capability}.")
    return url


def _ns() -> str:
    return f"papilio-store:{{{uuid4().hex}}}"


@store.model
class Node(store.Model):
    host: str
    port: int = 0


@store.model
class Data(store.Model):
    name: str
    nested: Node
    active: bool = False
    count: int = 0
    tags: list[str] | None = None


@pytest.mark.parametrize("protocol", [2, 3])
def test_hash_field_expiry(protocol: Literal[2, 3]) -> None:
    url = _url("hash_ttl")

    async def verify() -> None:
        async with Client.from_url(url, protocol=protocol) as db:
            records = store.Hash(db, Node, ns=_ns())
            try:
                assert await records.write_fields_with_expiry("one", 60_000, port=42)
                assert await records.write_fields_with_expiry(
                    "one", 60_000, condition="FNX", host="a"
                )
                assert not await records.write_fields_with_expiry(
                    "one", 60_000, condition="FNX", host="b"
                )
                assert await records.get("one") == Node("a", 42)
                assert await records.ttl_ms("one") == -1
                assert await records.expire_fields(
                    "one", 30_000, "host", "missing"
                ) == [1, -2]
                host, port = await records.field_ttls("one", "host", "port")
                assert 0 < host <= 30_000 and 0 < port <= 60_000
                assert await records.persist_fields("one", "port") == [1]
                assert await records.field_ttls("one", "port") == [-1]
            finally:
                await records.delete("one")

    run(verify())


@pytest.mark.parametrize("protocol", [2, 3])
def test_native_documents(protocol: Literal[2, 3]) -> None:
    url = _url("json")
    pytest.importorskip("pydantic")

    async def verify() -> None:
        async with Client.from_url(url, protocol=protocol) as db:
            documents = store.Json(db, Data, ns=_ns())
            first = Data("a", Node("local"), tags=[])
            try:
                assert await documents.get("a") is None
                assert await documents.write("a", first, nx=True)
                assert not await documents.write("a", first, nx=True)
                assert await documents.get("a") == first
                assert await documents.write_path("a", "$.tags", None)
                assert await documents.get_path("a", "$.tags") == [None]
                assert await documents.get_path("a", "$.missing") == []
                assert await documents.write_path("a", "$.tags", ["x", "y"])
                assert await documents.array_append("a", "$.tags", "z") == [3]
                assert await documents.array_length("a", "$.tags") == [3]
                assert await documents.array_pop("a", "$.tags") == ["z"]
                assert await documents.object_length("a", "$.nested") == [2]
                names = await documents.object_keys("a", "$.nested")
                assert names in ([[b"host", b"port"]], [["host", "port"]])
                assert await documents.incr("a", "$.count", 2) == [2]
                assert await documents.toggle("a", "$.active") == [1]
                assert await documents.delete_path("a", "$.tags") == 1
                assert await documents.get("a") == Data(
                    "a", Node("local"), active=True, count=2
                )
                assert await documents.get_many(["a", "missing", "a"]) == [
                    Data("a", Node("local"), active=True, count=2),
                    None,
                    Data("a", Node("local"), active=True, count=2),
                ]
                if "json_mset" in getenv("PAPILIO_TEST_STORE_CAPABILITIES", "").split(
                    ","
                ):
                    assert await documents.write_many(
                        {"a": first, "b": Data("b", Node("prod"))}
                    )
                    assert await documents.get("b") == Data("b", Node("prod"))
            finally:
                await db.delete(documents.key("a"), documents.key("b"))

    run(verify())


@pytest.mark.parametrize("protocol", [2, 3])
def test_bloom(protocol: Literal[2, 3]) -> None:
    url = _url("bloom")

    async def verify() -> None:
        async with Client.from_url(url, protocol=protocol) as db:
            bloom = store.Bloom(db, ns=_ns())
            try:
                assert await bloom.reserve("x", 0.001, 100, expansion=2)
                assert await bloom.add("x", b"a")
                assert not await bloom.add("x", b"a")
                assert await bloom.add_many("x", b"b", b"b", b"c") == [
                    True,
                    False,
                    True,
                ]
                assert await bloom.insert("x", b"d", no_create=True) == [True]
                assert await bloom.contains("x", b"a")
                assert await bloom.contains_many("x", b"a", b"d") == [True, True]
                assert await bloom.info("x")
            finally:
                await bloom.delete("x")

    run(verify())


@pytest.mark.parametrize("protocol", [2, 3])
def test_redis_sketches(protocol: Literal[2, 3]) -> None:
    url = _url("redis_sketches")

    async def verify() -> None:
        async with Client.from_url(url, protocol=protocol) as db:
            ns = _ns()
            cuckoo = store.Cuckoo(db, ns=ns)
            cms = store.CMS(db, ns=ns)
            top = store.TopK(db, ns=ns)
            digest = store.TDigest(db, ns=ns)
            try:
                assert await cuckoo.reserve("c", 100, bucket_size=2)
                assert await cuckoo.add("c", b"a")
                assert not await cuckoo.add("c", b"a", nx=True)
                assert await cuckoo.insert("c", b"b", b"b", nx=True) == [1, 0]
                assert await cuckoo.contains_many("c", b"a", b"b") == [True, True]
                assert await cuckoo.count("c", b"a") == 1
                assert await cuckoo.remove("c", b"a")
                assert await cuckoo.info("c")

                assert await cms.create("f", 100, 4)
                assert await cms.create("f2", 100, 4)
                assert await cms.create("f3", 100, 4)
                assert await cms.create_by_probability("fp", 0.002, 0.01)
                counts: dict[str, int] = {"a": 4, "b": 2}
                assert await cms.incr("f", counts) == [4, 2]
                assert await cms.incr("f2", {b"a": 1}) == [1]
                assert await cms.merge_to("f3", "f", "f2", weights=[2, 3])
                assert await cms.query("f3", b"b", b"a") == [4, 11]
                assert (await cms.info("f"))["width"] == 100

                assert await top.reserve("tk", 2)
                assert await top.add("tk", b"a", b"b") == [None, None]
                assert await top.incr("tk", {b"a": 4}) == [None]
                assert await top.query("tk", b"a", b"b", b"c") == [True, True, False]
                assert (await top.counts("tk"))[0] == store.Frequency(b"a", 5)
                assert (await top.info("tk"))["decay"] == pytest.approx(0.9)

                assert await digest.create("d")
                assert await digest.add("d", 1, 2, 3, 10)
                assert await digest.min("d") == 1
                assert await digest.max("d") == 10
                assert await digest.quantile("d", 0, 1) == [1, 10]
                assert await digest.cdf("d", 0, 11) == [0, 1]
                assert await digest.rank("d", 0, 11) == [-1, 4]
                assert await digest.by_rank("d", 0, 3) == [1, 10]
                assert await digest.merge_to("d2", "d")
                assert await digest.max("d2") == 10
                assert await digest.reset("d2")
                assert await digest.info("d2")
            finally:
                await db.delete(
                    *(
                        f"{ns}:{suffix}"
                        for suffix in ("c", "f", "f2", "f3", "fp", "tk", "d", "d2")
                    )
                )

    run(verify())


@pytest.mark.parametrize("protocol", [2, 3])
def test_array(protocol: Literal[2, 3]) -> None:
    url = _url("array")

    async def verify() -> None:
        async with Client.from_url(url, protocol=protocol) as db:
            ns = _ns()
            arrays = store.Array(db, ns=ns)
            try:
                assert await arrays.write("a", 2, b"", b"x") == 2
                assert await arrays.write_many("a", {7: b"y", 8: b"z"}) == 2
                assert await arrays.get("a", 2) == b""
                assert await arrays.get_many("a", 2, 5, 2, 8) == [b"", None, b"", b"z"]
                assert await arrays.range("a", 2, 4) == [b"", b"x", None]
                assert await arrays.scan("a", 0, 100, limit=3) == [
                    store.ArrayItem(2, b""),
                    store.ArrayItem(3, b"x"),
                    store.ArrayItem(7, b"y"),
                ]
                assert await arrays.length("a") == 9
                assert await arrays.count("a") == 4
                assert await arrays.remove("a", 3, 12) == 1
                assert await arrays.remove_range("a", 7, 8) == 2

            finally:
                await arrays.delete("a")

    run(verify())


@pytest.mark.parametrize("protocol", [2, 3])
def test_vectors(protocol: Literal[2, 3]) -> None:
    url = _url("vector")

    async def verify() -> None:
        async with Client.from_url(url, protocol=protocol) as db:
            vector = store.VectorSet(db, ns=_ns())
            try:
                assert await vector.add(
                    "v", b"a", (1.0, 0.0), attributes={"region": "eu"}
                )
                assert await vector.add("v", b"b", (0.0, 1.0))
                assert await vector.count("v") == 2
                assert await vector.dimension("v") == 2
                assert await vector.get("v", b"a") == [1, 0]
                assert await vector.get_attributes("v", b"a") == {"region": "eu"}
                matches = await vector.similar(
                    "v", store.VectorMember(b"a"), with_attributes=True, count=2
                )
                assert matches == [
                    store.VectorHit(b"a", 1, {"region": "eu"}),
                    store.VectorHit(b"b", 0.5),
                ]
                assert (await vector.similar("v", (1, 0), count=1))[0].member == b"a"
                assert await vector.write_attributes("v", b"a", None)
                assert await vector.remove("v", b"b")
            finally:
                await vector.delete("v")

    run(verify())


@pytest.mark.parametrize("protocol", [2, 3])
def test_timeseries(protocol: Literal[2, 3]) -> None:
    url = _url("timeseries")

    async def verify() -> None:
        async with Client.from_url(url, protocol=protocol) as db:
            series = store.TimeSeries(db, ns=_ns())
            label = uuid4().hex
            try:
                assert await series.create(
                    "raw", retention_ms=1_000, duplicate="LAST", labels={"site": label}
                )
                assert await series.create("compact")
                assert await series.create_rule("raw", "compact", "AVG", 5)
                assert await series.add("raw", 1, 1.0) == 1
                assert await series.add_many(
                    "raw", store.Sample(2, 3.0), store.Sample(7, 2.0)
                ) == [2, 7]
                assert await series.get("raw") == (7, 2)
                assert await series.range("raw", reverse=True, count=2) == [
                    (7, 2),
                    (2, 3),
                ]
                assert await series.range(
                    "raw", aggregate=store.Aggregation("AVG", 5)
                ) == [(0, 2), (5, 2)]
                assert await series.query_keys(f"site={label}") == [
                    series.key("raw").encode()
                ]
                result = await series.query_latest(f"site={label}", with_labels=True)
                assert result == [
                    store.Series(
                        series.key("raw").encode(),
                        {b"site": label.encode()},
                        [store.Sample(7, 2)],
                    )
                ]
                result = await series.query_range(
                    f"site={label}", start=1, end=2, with_labels=True
                )
                assert result[0].samples == [(1, 1), (2, 3)]
                assert await series.get("compact") == (0, 2)
                added = await series.add_to_many(
                    (("raw", store.Sample(8, 4)), ("missing", store.Sample(8, 0)))
                )
                assert added[0] == 8
                assert isinstance(added[1], ResponseError)
                assert await series.delete_rule("raw", "compact")
                assert await series.alter("raw", retention_ms=2_000)
                assert await series.delete_range("raw", 1, 2) == 2
            finally:
                await db.delete(series.key("raw"), series.key("compact"))

    run(verify())


@pytest.mark.parametrize("protocol", [2, 3])
def test_valkey_path_hash(protocol: Literal[2, 3]) -> None:
    url = _url("path_hashes")

    async def verify() -> None:
        async with Client.from_url(url, protocol=protocol) as db:
            routes = store.PathHash(db, Node, ns=_ns())
            paths: dict[str, Node] = {
                "app": Node("local"),
                "app/api": Node("api", 8080),
            }
            try:
                assert await routes.get("r", "app") is None
                assert await routes.write_many("r", paths)
                assert await routes.get("r", "app/api") == Node("api", 8080)
                assert not await routes.write("r", "app", Node("bad"), condition="FNX")
                assert await routes.write("r", "app/web", Node("web"), condition="FNX")
                assert await routes.patch("r", "app", port=8081)
                assert await routes.has_path("r", "app")
                assert await routes.read_fields("r", "app", "host", "missing") == [
                    b"local",
                    None,
                ]
                assert await routes.read_many_fields(
                    "r", [("app", ("port",)), ("app/api", ("host",))]
                ) == [b"8081", b"api"]
                assert (await routes.prefixes("r", "app/api/deeper", count=1))[
                    0
                ] == store.PathRecord(b"app/api", Node("api", 8080))
                assert await routes.count_paths("r", prefix="app/") == 2
                cursor, page = await routes.scan_paths("r", count=1)
                assert cursor != b"0" and page == [b"app"]
                assert (await routes.scan_paths("r", cursor))[1] == [
                    b"app/api",
                    b"app/web",
                ]
                assert await routes.scan_fields("r", "app", match="h*") == (
                    0,
                    {b"host": b"local"},
                )
                assert await routes.unset("r", "app", "port") == 1
                assert await routes.remove_path("r", "app/", with_subpaths=True) == 2
            finally:
                await routes.delete("r")

    run(verify())


@pytest.mark.parametrize("protocol", [2, 3])
def test_valkey_large_object(protocol: Literal[2, 3]) -> None:
    url = _url("large_object")

    async def verify() -> None:
        async with Client.from_url(url, protocol=protocol) as db:
            objects = store.LargeObject(db, ns=_ns())
            try:
                assert await objects.get("b") is None
                assert await objects.write("b", b"\x00\xff" * 2048)
                assert await objects.get("b") == b"\x00\xff" * 2048
                assert await objects.length("b") == 4096
                assert await objects.checksum("b") is not None
                assert await objects.tier("b")
                assert await objects.write("b", b"B")
                assert await objects.get("b") == b"B"
            finally:
                await objects.delete("b")

    run(verify())


@pytest.mark.parametrize("protocol", [2, 3])
def test_versioned_atomic_commands(protocol: Literal[2, 3]) -> None:
    url = _url("conditional")

    async def verify() -> None:
        async with Client.from_url(url, protocol=protocol) as db:
            ns = _ns()
            values = store.String(db, ns=ns)
            events = store.Stream(db, Node, ns=ns)
            try:
                assert await values.write("a", b"v1", ttl=60_000)
                assert not await values.compare_and_write("a", b"wrong", b"v2")
                assert await values.compare_and_write("a", b"v1", b"v2", keep_ttl=True)
                assert await values.get("a") == b"v2"
                assert 0 < await values.ttl_ms("a") <= 60_000

                assert await events.create_group("s", "g", id="0", make_stream=True)
                assert await events.append("s", Node("local"), id="1-0") == b"1-0"
                assert await events.read_group("g", "c", {"s": ">"})
                assert await events.ack_delete("s", "g", "1-0") == [1]
                assert await events.length("s") == 0
            finally:
                await db.delete(values.key("a"), events.key("s"))

    run(verify())


def test_native_documents_use_one_command_per_operation() -> None:
    url = _url("json")
    pytest.importorskip("pydantic")

    async def verify() -> None:
        async with Client.from_url(url) as db:
            documents = store.Json(db, Data, ns=_ns())

            async def calls() -> dict[str, int]:
                stats = cast(
                    dict[str, dict[str, int]], await db.execute("INFO", "commandstats")
                )
                return {
                    name.lower(): details["calls"]
                    for name, details in stats.items()
                    if name != "cmdstat_info"
                }

            try:
                before = await calls()
                doc = Data("a", Node("local"))
                assert await documents.write("u", doc)
                assert await documents.get("u") == doc
                after = await calls()
                assert {
                    name: total - before.get(name, 0)
                    for name, total in after.items()
                    if total != before.get(name, 0)
                } == {"cmdstat_json.get": 1, "cmdstat_json.set": 1}
            finally:
                await documents.delete("u")

    run(verify())


def test_valkey_does_not_emulate_redis_arrays() -> None:
    url = _url("path_hashes")

    async def verify() -> None:
        async with Client.from_url(url) as db:
            arrays = store.Array(db, ns=_ns())
            if await db.execute("COMMAND INFO", "ARGET") != [None]:
                pytest.skip("This Valkey server now provides native Array commands.")
            with pytest.raises(ResponseError, match="unknown command"):
                await arrays.get("missing", 0)

    run(verify())
