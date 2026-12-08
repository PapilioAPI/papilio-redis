# Typed stores

Use a store when you want a ready-made API for a particular Redis or Valkey
data structure. A store borrows an async `Client` or `ClusterClient`. Bind
it once beside the client, or return it from an application-scoped Dishka
provider. Binding sends no commands and opens no connection of its own.

## Records, snapshots, and documents

```python
from papilio_redis import Client, store


@store.model
class Profile(store.Model):
    ns = "profiles"
    name: str
    visits: int = 0
    active: bool = True
    nickname: str | None = None


async def save_profile(url: str) -> Profile | None:
    async with Client.from_url(url) as db:
        profiles = store.Hash(db, Profile)
        await profiles.write(42, Profile(name="Sara"))
        await profiles.patch(42, active=False)
        await profiles.incr(42, "visits")
        return await profiles.get(42)
```

`@store.model` is a standard `dataclass(slots=True)` with a typed
constructor. Decorate each subclass that adds fields. `ns` is a class
setting, not a stored field. A binding can override it with `ns=`. Raw
stores require an explicit namespace and infer text or binary results from
the client.

| Binding | Use it for | Wire representation |
| --- | --- | --- |
| `store.Hash(db, Profile)` | Independently readable and updatable fields | A flat native hash |
| `store.Stream(db, Profile)` | A typed stream entry payload, without embedding its ID in the model | Native fields on each entry |
| `store.PathHash(db, Profile, ns="routes")` | Typed records looked up by exact paths and byte prefixes | A native Valkey path hash |
| `store.String(db, ns="snapshots", codec=store.JsonCodec(Profile))` | Atomic replacement of an opaque snapshot | Serialized bytes |
| `store.Json(db, Profile, ns="documents")` | Nested records with native path reads and updates | A native JSON document |

Flat records accept `str`, `bytes` on binary clients, `bool`, `int`, finite
`float`, and their optional variants. The store prepares the schema once.
A hash write merges fields. An optional `None` is omitted, not deleted.
Use `unset()` to clear a field. `patch()` validates names and values at the
bound schema before sending one `HSET`. `read_fields()` returns raw scalar
values, not an incomplete model. Invalid stored data is an error, not a miss.

Install `papilio-redis[models]` for the prepared Pydantic `JsonCodec` and
the typed `Json` store. Raw stores and flat records need no extra.
`String`, `List`, `Set`, `ZSet`, and `Array` can accept any compatible
binary codec with `encode(value) -> bytes` and `decode(bytes) -> value`.
Use a stable codec for set-member identity. Decoded set members must be
hashable. `Json.get()` returns the root model. `get_path()` returns the
server's path result, including multiple matches and explicit JSON nulls.
It does not try to build a root model.

## Choose a native structure

| Store | Main operations |
| --- | --- |
| `String` | Conditional writes, TTL, ordered batches with missing positions, get-and-delete, get-and-expire, raw ranges and counters, and versioned compare-and-write |
| `Hash` | Full records, field projections, patch, unset, native increments, scans, and separately versioned field expiry |
| `List` | Push, single and batch pop, insert, range and trim, indexed reads and writes, move and explicit blocking variants |
| `Set` | Membership, random sampling, scans, moves, union, intersection, difference, and server-side destinations |
| `ZSet` | Scores and ranks, rank/score/lex ranges, min/max pop, scans, and weighted combinations |
| `Stream` | Append, read/range, trim, consumer groups, pending entries, claim/autoclaim, and versioned acknowledge-and-delete |
| `Geo` | Positions, distance, geohash, and radius or box search around a point or member, with optional distance and coordinates |
| `Bitmap` / `BitField` | Native bit counts and operators, packed integer reads, updates and overflow policies |
| `HyperLogLog` | Add, approximate cardinality, and merge |
| `Json` | Typed documents, raw paths, array and object operations, native increments, toggle, and native batches |
| `Array` | Sparse integer indexes, missing positions, indexed writes, cursor insertion, length, count, removal, and sparse range scans |
| `VectorSet` | Native vectors with explicit dimensions or packed FP32, member attributes, and scored similarity results |
| `TimeSeries` | Samples, retention and duplicates, label queries, aggregation and compaction rules |
| `Bloom` / `Cuckoo` | Probabilistic membership, capacity and batch operations. Cuckoo also counts or removes known insertions. |
| `CMS` / `TopK` / `TDigest` | Approximate frequencies, top candidates or distribution statistics. These do not store the original records. |
| `PathHash` | Exact and batched path records, ancestor lookup, prefix deletion and path/field scans |
| `LargeObject` | Experimental Valkey TCP reads and writes of opaque bytes, length, checksum, and tier |

```python
queue = store.List(db, ns="{jobs}:queue")
await queue.push_right("email", b"welcome", b"welcome")
assert await queue.pop_many("email", 2) == [b"welcome", b"welcome"]

events = store.Stream(db, Profile, ns="{visits}:events")
await events.append("daily", Profile(name="Sara"))
entries = await events.range("daily")  # list[store.Entry[Profile]]
```

Group-history reads can include a deleted entry whose pending group reference
still exists. This returns the entry ID with `payload=None`. Acknowledgement
is explicit. No store starts a background task, retries a command itself, or
scans a namespace to fetch related records.

## Capability and key scope

| Capability | Server requirement |
| --- | --- |
| Portable structures | Redis 8.0 and Valkey 8.1 are the tested baseline versions |
| Hash field expiry | Redis 7.4 for field TTL commands, Redis 8.0 for `HSETEX`, or Valkey 9.0 |
| String compare-and-write | Redis 8.4 or Valkey 9.2 with `SET IFEQ` |
| Stream acknowledge-and-delete | Redis 8.2 or Valkey 9.2 with `XACKDEL` |
| Native JSON and Bloom | Redis with JSON and Bloom enabled, or Valkey with the relevant Bundle modules |
| Array | Redis 8.8 or later |
| VectorSet | Redis 8.0 or later with native vector sets |
| TimeSeries, Cuckoo, CMS, TopK and TDigest | Redis with the corresponding TimeSeries or Bloom commands enabled |
| PathHash | Valkey 9.2 or later |
| LargeObject | Valkey Large Object module 0.x. Binary client and TCP only. The module does not persist or replicate payloads and its blocking commands cannot run in a transaction. |

The stores never emulate a missing command. For server options not exposed by
the store, use `db.native`, `db.modules`, or `db.execute` and the physical
key from `my_store.key(id)`.

The physical key is `f"{ns}:{id}"`. Choose a different namespace for a
different representation. `expire()` changes the key's lifetime and
`Hash.expire_fields()` changes only selected fields. In-place hash writes
preserve key expiry. Multi-key operations follow native Cluster slot rules.
Use an explicit hash tag such as `"{jobs}:queue"` for a same-slot batch.
`String.get_many_nonatomic()` and `write_many_nonatomic()` explicitly permit
cross-slot work without an atomic guarantee. TimeSeries label queries are
server-wide, so filter by an application or tenant label if needed. Scan
cursors are not snapshots.
