from asyncio import create_task, run, sleep
from dataclasses import fields, is_dataclass
from os import getenv
from typing import Literal, assert_type, cast
from unittest.mock import patch
from uuid import uuid4

import pytest

from papilio_redis import Client, ClusterClient, store
from papilio_redis.exceptions import RedisClusterException


@store.model
class Profile(store.Model):
    ns = "profiles"
    name: str
    visits: int = 0
    active: bool = True
    nickname: str | None = None


@store.model
class RegionProfile(Profile):
    region: str = "eu"


@store.model
class Binary(store.Model):
    payload: bytes


@store.model
class Unsupported(store.Model):
    nested: list[str]


@store.model
class Detail(store.Model):
    nickname: str | None = None
    tags: list[str] | None = None


@store.model
class Document(store.Model):
    ns = "documents"
    detail: Detail
    active: bool = True
    visits: int = 0


def _url() -> str:
    url = getenv("PAPILIO_TEST_REDIS_URL")
    if not url:
        pytest.skip("Set PAPILIO_TEST_REDIS_URL to run against Redis or Valkey.")
    return url


def _ns() -> str:
    return f"papilio-store:{{{uuid4().hex}}}"


def test_binding_models_and_modes() -> None:
    model = RegionProfile(name="")
    assert is_dataclass(model)
    assert not hasattr(model, "__dict__")
    assert type(model).ns == "profiles"
    assert [f.name for f in fields(model)] == [
        "name",
        "visits",
        "active",
        "nickname",
        "region",
    ]

    async def verify() -> None:
        async with (
            Client.from_url("redis://127.0.0.1:1") as binary,
            Client.from_url("redis://127.0.0.1:1", decode_responses=True) as text,
        ):
            assert_type(store.String(binary, ns="ns"), store.String[bytes])
            assert_type(store.String(text, ns="ns"), store.String[str])
            assert_type(store.List(binary, ns="ns"), store.List[bytes])
            assert_type(store.Hash(binary, ns="ns"), store.Hash[dict[bytes, bytes]])
            assert_type(store.Hash(text, ns="ns"), store.Hash[dict[str, str]])
            assert_type(store.Hash(binary, Profile), store.Hash[Profile])
            assert_type(store.Stream(binary, Profile), store.Stream[Profile])
            assert_type(store.PathHash(binary, Profile), store.PathHash[Profile])
            profiles = store.Hash(binary, Profile)
            assert profiles.key(42) == "profiles:42"
            with pytest.raises(ValueError, match="Unknown"):
                await profiles.patch("u", deleted=True)
            with pytest.raises(ValueError, match="Expected bool"):
                await profiles.patch("u", active=1)
            with pytest.raises(ValueError, match="Expected str"):
                await profiles.patch("u", nickname=None)
            with pytest.raises(TypeError, match="Unsupported"):
                store.Hash(binary, Unsupported, ns="ns")
            with pytest.raises(TypeError, match="Unsupported"):
                store.Hash(text, Binary, ns="ns")
            with pytest.raises(ValueError, match="namespace"):
                store.Hash(binary, Binary)

    run(verify())


@pytest.mark.parametrize("protocol", [2, 3])
def test_strings_records_and_codecs(protocol: Literal[2, 3]) -> None:
    url = _url()

    async def verify() -> None:
        async with Client.from_url(url, protocol=protocol) as db:
            ns = _ns()
            raw = store.String(db, ns=ns)
            profiles = store.Hash(db, Profile, ns=ns)
            try:
                assert await raw.get("a") is None
                assert await raw.write("a", b"", ttl=60_000, nx=True)
                assert not await raw.write("a", b"no", nx=True)
                assert await raw.get_many(["a", "missing", "a"]) == [b"", None, b""]
                assert await raw.write("a", b"A", keep_ttl=True)
                assert 0 < await raw.ttl_ms("a") <= 60_000
                assert await raw.append("a", b"B") == 2
                assert await raw.length("a") == 2
                assert await raw.range("a", 0, 0) == b"A"
                snapshot: dict[str, bytes] = {"a": b"new", "b": b"2"}
                assert await raw.write_many(snapshot)
                assert await raw.incr("b", 3) == 5
                assert await raw.incr_float("b", 0.5) == 5.5
                assert await raw.get_expire("b", ttl=60_000) == b"5.5"
                assert await raw.get_delete("b") == b"5.5"

                assert await profiles.get("u") is None
                assert (
                    await profiles.write("u", Profile("", active=False, nickname="n"))
                    == 4
                )
                assert await profiles.expire("u", 60_000)
                assert await profiles.patch("u", active=True) == 0
                assert await profiles.incr("u", "visits", 2) == 2
                assert await profiles.write_fields("u", {"external": b"untouched"}) == 1
                assert await profiles.write("u", Profile("", visits=2)) == 0
                assert await profiles.get("u") == Profile("", visits=2, nickname="n")
                assert await profiles.unset("u", "nickname") == 1
                assert await profiles.read_fields("u", "active", "nickname") == [
                    b"1",
                    None,
                ]
                assert await profiles.set_if_absent("u", "nickname", "n2")
                assert not await profiles.set_if_absent("u", "nickname", "n3")
                assert await profiles.get_field("u", "nickname") == b"n2"
                assert b"external" in dict([item async for item in profiles.items("u")])
                assert 0 < await profiles.ttl_ms("u") <= 60_000
                await db.hset(profiles.key("u"), {"active": "invalid"})
                with pytest.raises(ValueError, match="boolean"):
                    await profiles.get("u")
                await profiles.write("u", Profile(""))
                await profiles.unset("u", "name")
                with pytest.raises(ValueError, match="Missing"):
                    await profiles.get("u")
            finally:
                await db.delete(raw.key("a"), raw.key("b"), profiles.key("u"))

        pytest.importorskip("pydantic")
        async with Client.from_url(url, protocol=protocol) as db:
            snapshots = store.String(db, ns=_ns(), codec=store.JsonCodec(Profile))
            queue = store.List(db, ns=_ns(), codec=store.JsonCodec(Profile))
            assert_type(snapshots, store.String[Profile])
            try:
                assert await snapshots.write(1, Profile("Sara", active=False))
                assert await snapshots.get(1) == Profile("Sara", active=False)
                with pytest.raises(TypeError, match="without a codec"):
                    await snapshots.append(1, Profile("No"))
                await queue.push_right(1, Profile("A"), Profile("B"), Profile("A"))
                assert await queue.pop_many(1, 2) == [Profile("A"), Profile("B")]
                assert await queue.pop_left(1) == Profile("A")
            finally:
                await db.delete(snapshots.key(1), queue.key(1))

    run(verify())


@pytest.mark.parametrize("protocol", [2, 3])
def test_collections(protocol: Literal[2, 3]) -> None:
    url = _url()

    async def verify() -> None:
        async with Client.from_url(url, protocol=protocol, decode_responses=True) as db:
            ns = _ns()
            queue = store.List(db, ns=ns)
            members = store.Set(db, ns=ns)
            scores = store.ZSet(db, ns=ns)
            try:
                assert await queue.pop_left("l") is None
                assert await queue.push_right("l", "a", "a", "c") == 3
                assert await queue.insert("l", "c", "b", where="BEFORE") == 4
                assert await queue.remove("l", "a", count=1) == 1
                assert await queue.range("l") == ["a", "b", "c"]
                assert await queue.write("l", 1, "d")
                assert await queue.get("l", 1) == "d"
                assert await queue.move("l", "l2") == "c"
                assert await queue.blocking_move("l2", "l", timeout=0.1) == "c"
                assert await queue.blocking_pop("l", timeout=0.1) == (
                    queue.key("l"),
                    "c",
                )
                assert await queue.pop_many("l", 2, side="RIGHT") == ["d", "a"]
                assert await queue.pop_many("l", 4) == []

                assert await members.add("s", "a", "a", "b") == 2
                assert await members.add("s2", "b", "c") == 2
                assert await members.contains_many("s", "a", "c") == [True, False]
                assert await members.intersection("s", "s2") == {"b"}
                assert await members.difference("s", "s2") == {"a"}
                assert await members.union("s", "s2") == {"a", "b", "c"}
                assert (
                    await members.combine_to("s3", "s", "s2", operation="intersection")
                    == 1
                )
                assert await members.move("s3", "s2", "b")
                assert set((await members.scan("s"))[1]) == {"a", "b"}
                assert len(await members.random_many("s", -4)) == 4
                assert await members.pop_many("s", 9) == {"a", "b"}

                assert await scores.add("z", {"b": 1.0, "a": 1.0, "c": 2.0}) == 3
                assert await scores.rank("z", "a") == 0
                assert await scores.range("z") == ["a", "b", "c"]
                assert await scores.range("z", "(1", "+inf", by="score") == ["c"]
                assert await scores.range_with_scores("z") == [
                    ("a", 1),
                    ("b", 1),
                    ("c", 2),
                ]
                assert await scores.scores("z", "a", "missing") == [1, None]
                assert await scores.incr("z", "a", 4) == 5
                assert await scores.add("z2", {"a": 1, "d": 3}) == 2
                assert await scores.combine("z", "z2", operation="intersection") == [
                    "a"
                ]
                assert await scores.combine_with_scores(
                    "z", "z2", operation="intersection"
                ) == [("a", 6)]
                assert await scores.combine_with_scores(
                    "z", "z2", operation="difference"
                ) == [("b", 1), ("c", 2)]
                assert (
                    await scores.combine_to(
                        "z3", "z", "z2", operation="union", weights=[1, 2]
                    )
                    == 4
                )
                assert await scores.pop_min("z3") == [("b", 1)]
                assert await scores.pop_max("z3") == [("a", 7)]
                assert await scores.remove_range("z3", 0, 0) == 1
                assert (await scores.scan("z3"))[1] == [("d", 6.0)]
            finally:
                await db.delete(
                    *(
                        f"{ns}:{suffix}"
                        for suffix in ("l", "l2", "s", "s2", "s3", "z", "z2", "z3")
                    )
                )

    run(verify())


@pytest.mark.parametrize("protocol", [2, 3])
def test_stream_and_numeric_stores(protocol: Literal[2, 3]) -> None:
    url = _url()

    async def verify() -> None:
        async with Client.from_url(url, protocol=protocol) as db:
            ns = _ns()
            events = store.Stream(db, Profile, ns=ns)
            geo = store.Geo(db, ns=ns)
            bits = store.Bitmap(db, ns=ns)
            packed = store.BitField(db, ns=ns)
            unique = store.HyperLogLog(db, ns=ns)
            try:
                assert await events.create_group(
                    "s", "workers", id="0", make_stream=True
                )
                assert await events.append("s", Profile("A"), id="1-0") == b"1-0"
                assert await events.append("s", Profile("B"), id="2-0") == b"2-0"
                assert [
                    e.payload.name for e in await events.range("s", reverse=True)
                ] == ["B", "A"]
                selected: dict[str, str] = {"s": "0"}
                assert (await events.read(selected))[0].key == events.key("s").encode()
                assert await events.read({"missing": "0"}) == []
                delivered = await events.read_group("workers", "a", {"s": ">"})
                assert [entry.id for entry in delivered[0].entries] == [b"1-0", b"2-0"]
                assert (await events.pending("s", "workers")).total == 2
                pending = await events.pending_entries("s", "workers", 2)
                assert [(item.id, item.consumer) for item in pending] == [
                    (b"1-0", b"a"),
                    (b"2-0", b"a"),
                ]
                assert (await events.claim("s", "workers", "b", 0, "1-0"))[
                    0
                ].id == b"1-0"
                assert (
                    len((await events.auto_claim("s", "workers", "b", 0)).entries) == 2
                )
                assert await events.ack("s", "workers", "1-0") == 1
                assert await events.remove("s", "1-0") == 1
                assert await events.remove("s", "2-0") == 1
                history = await events.read_group("workers", "b", {"s": "0"})
                assert history[0].entries == [store.Entry(b"2-0", None)]
                assert await events.append("s", Profile("C"), id="3-0") == b"3-0"
                assert await events.destroy_group("s", "workers")
                assert await events.trim("s", maxlen=0, approximate=False) == 1
                task = create_task(events.read({"missing": "$"}, block_ms=0))
                await sleep(0.01)
                task.cancel()
                with pytest.raises(BaseException) as error:
                    await task
                assert type(error.value).__name__ == "CancelledError"
                assert await db.ping()

                assert (
                    await geo.add("g", b"rome", store.GeoPoint(12.4964, 41.9028)) == 1
                )
                assert (
                    await geo.add("g", b"florence", store.GeoPoint(11.2558, 43.7696))
                    == 1
                )
                assert (await geo.positions("g", b"rome", b"absent"))[1] is None
                assert await geo.hashes("g", b"rome")
                result = await geo.search(
                    "g",
                    b"rome",
                    store.Radius(300),
                    unit="km",
                    sort="ASC",
                    with_distance=True,
                    with_point=True,
                )
                assert [hit.member for hit in result] == [b"rome", b"florence"]
                assert result[1].distance == pytest.approx(231.4, abs=1.0)
                assert result[0].point == pytest.approx((12.4964, 41.9028), abs=1e-4)
                assert (
                    await geo.search_to(
                        "g2", "g", b"rome", store.Box(100, 100), unit="km"
                    )
                    == 1
                )

                assert await bits.write("b", 1, 1) == 0
                assert await bits.get("b", 1) == 1
                assert await bits.position("b", 1) == 1
                assert await bits.count("b", 0, 7, unit="BIT") == 1
                assert await bits.combine_to("b2", "b", operation="NOT") == 1
                assert await bits.count("b2") == 7
                assert await packed.apply(
                    "p",
                    store.BitSet("u4", 0, 15),
                    store.Overflow("FAIL"),
                    store.BitIncr("u4", 0, 1),
                    store.BitGet("u4", 0),
                ) == [0, None, 15]
                assert await packed.read("p", store.BitGet("u4", 0)) == [15]

                assert await unique.add("h", b"a", b"b")
                assert await unique.add("h2", b"b", b"c")
                assert await unique.estimate("h", "h2") == 3
                assert await unique.merge_to("h3", "h", "h2")
                assert await unique.estimate("h3") == 3
            finally:
                await db.delete(
                    *(
                        f"{ns}:{suffix}"
                        for suffix in ("s", "g", "g2", "b", "b2", "p", "h", "h2", "h3")
                    )
                )

    run(verify())


@pytest.mark.parametrize("protocol", [2, 3])
def test_cluster_key_scope(protocol: Literal[2, 3]) -> None:
    url = getenv("PAPILIO_TEST_REDIS_CLUSTER_URL")
    if not url:
        pytest.skip("Set PAPILIO_TEST_REDIS_CLUSTER_URL for live Cluster tests.")

    async def verify() -> None:
        async with ClusterClient.from_url(url, protocol=protocol) as db:
            same_slot = store.String(db, ns=_ns())
            split_slot = store.String(db, ns=f"papilio-store:{uuid4().hex}")
            names = ("{north}", "{south}")
            try:
                assert await same_slot.write_many({"a": b"A", "b": b"B"})
                assert await same_slot.get_many(["b", "missing", "a", "b"]) == [
                    b"B",
                    None,
                    b"A",
                    b"B",
                ]
                assert await split_slot.write_many_nonatomic(
                    {names[0]: b"A", names[1]: b"B"}
                )
                with pytest.raises(RedisClusterException, match="[Ss]lot"):
                    await split_slot.get_many(names)
                assert await split_slot.get_many_nonatomic(
                    [*names, "missing", names[0]]
                ) == [b"A", b"B", None, b"A"]
                profiles = store.Hash(db, Profile, ns=_ns())
                try:
                    assert await profiles.write("a", Profile("A")) == 3
                    assert await profiles.patch("a", active=False) == 0
                    assert await profiles.get("a") == Profile("A", active=False)
                finally:
                    await profiles.delete("a")
            finally:
                await db.delete(same_slot.key("a"), same_slot.key("b"))
                for id in names:
                    await split_slot.delete(id)

    run(verify())


def test_model_writes_and_reads_each_use_one_native_command() -> None:
    url = _url()

    async def verify() -> None:
        async with Client.from_url(url) as db:
            profiles = store.Hash(db, Profile, ns=_ns())

            async def calls() -> dict[str, int]:
                stats = cast(
                    dict[str, dict[str, int]], await db.execute("INFO", "commandstats")
                )
                return {
                    name: details["calls"]
                    for name, details in stats.items()
                    if name != "cmdstat_info"
                }

            try:
                before = await calls()
                with patch(
                    "papilio_redis._internal._store._record.get_type_hints",
                    side_effect=AssertionError("Schema inspected again"),
                ):
                    assert await profiles.write("u", Profile("A")) == 3
                    assert await profiles.patch("u", active=False) == 0
                    assert await profiles.get("u") == Profile("A", active=False)
                after = await calls()
                assert {
                    name: total - before.get(name, 0)
                    for name, total in after.items()
                    if total != before.get(name, 0)
                } == {"cmdstat_hgetall": 1, "cmdstat_hset": 2}
            finally:
                await profiles.delete("u")

    run(verify())
