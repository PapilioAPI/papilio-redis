# Async client

```bash
python -m pip install .
```

```python
from papilio_redis import Client


async def read_name(url: str) -> str | None:
    async with Client.from_url(url, decode_responses=True) as db:
        await db.set("catalog:name", "Keyboard", px=30_000)
        return await db.get("catalog:name")
```

Binary mode is the default. `Client[bytes]` returns bytes for string-like
replies. `decode_responses=True` selects `Client[str]`. Set response mode
through the Python options. The factories use redis-py's
unified response profile for both RESP2 and RESP3.

## Connections and lifetime

| Connection | Entry point |
| --- | --- |
| Standalone | `Client.from_url(url)` with a `redis://`, `rediss://` or `unix://` URL |
| Waiting pool | Set `pool_timeout` and optionally `max_connections` on `Client.from_url` |
| Existing pool | `Client.from_pool(pool)` borrows the pool |
| Existing client | `Client.borrow(native)` or `ClusterClient.borrow(native)` retains the caller's ownership |
| Cluster | `ClusterClient.from_url(url)` uses native cluster routing and pools |
| Sentinel | `Client.from_sentinel(sentinel, service_name)` uses the caller's native async Sentinel manager |

Use `async with` or call `aclose()` for a client that owns connections.
Borrowed resources must use matching `decode_responses` and
`legacy_responses=False`. Closing a Sentinel-backed client closes its
connection pool. Close the Sentinel manager at the composition boundary
when the application owns it.

Use the native client or pool when a deployment needs options outside the
typed constructor. The application can configure socket and connection
timeouts, protocol, authentication, TLS and retry. Clients opened by
Papilio default to zero automatic retries for connection failures.

## Commands

The client types common key, string, hash, list, set, sorted set, stream,
geo, bitmap, bitfield and HyperLogLog operations. `native` is the complete
redis-py client, including administration and advanced options.
Use `modules` for JSON, Search, TimeSeries, VectorSet, Bloom, Cuckoo,
Count-Min Sketch, TopK and t-digest command groups. The server must
implement the chosen command. No extra Papilio adapter is required for
an arbitrary command that the driver and server can execute.

```python
await db.execute("PHSET", "routing", "/api", "FIELDS", 1, "service", "v2")
```

This command requires Valkey 9.2. Raw replies have the type `object`.
The driver may apply a response callback before returning a native reply.

Use a new pipeline or Pub/Sub object for each operation. In Cluster,
same-slot operations can use native transactions. `mget_nonatomic` and
`mset_nonatomic` operate across slots with separate writes per slot.

## Lua

```python
source = "return redis.call('GET', KEYS[1])"

reply = await db.eval(source, keys=["catalog:name"], read_only=True)
sha = await db.native.script_load(source)
cached = await db.evalsha(sha, keys=["catalog:name"], read_only=True)

read_name = db.script(source)
value = await read_name(keys=["catalog:name"])
```

`script()` uses the driver's registered script support for cache misses.
`fcall()` invokes an installed Redis Function. Its `read_only` option
uses the native read-only command. Pass cluster keys in the same slot
when an operation accesses several keys.

## Exceptions

Import errors from `papilio_redis.exceptions`. Operations on `Client` and
`ClusterClient`, including `execute()` and Lua, translate known generic
server responses after redis-py handles routing, retries, or script cache
recovery. There is no context manager to enable this behavior.

```python
from papilio_redis.exceptions import WrongTypeExc

try:
    name = await db.get("catalog:name")
except WrongTypeExc as exc:
    print(exc.status_code, str(exc))
```

A missing key still returns `None`. The exceptions added by Papilio are:

| Code | Exception | Meaning |
| --- | --- | --- |
| `WRONGTYPE` | `WrongTypeExc` | The key holds an incompatible data type. |
| `NOGROUP` | `NoGroupExc` | The stream or its consumer group is missing. |
| `BUSYGROUP` | `BusyGroupExc` | The stream already has a group with that name. |
| `BUSY` | `BusyExc` | The server rejected the command while busy. |

Each is a `ResponseError` with the original `status_code`, message, and
exception cause. Native exceptions and unrecognized replies, such as a
module-specific response or a generic `ERR`, pass through unchanged.

### Streams

If setup runs more than once, catch only the duplicate-group error.
Authentication failures and other errors still propagate.

```python
from papilio_redis.exceptions import BusyGroupExc

try:
    await db.xgroup_create("orders", "workers", mkstream=True)
except BusyGroupExc:
    pass
```

### Native errors

Catch errors such as `AuthenticationError`, `ConnectionError`, `TimeoutError`,
`WatchError`, and `NoScriptError` from the same public import path. They are
still the redis-py classes. `evalsha()` can raise `NoScriptError`, while a
registered `db.script(source)` handles that cache miss through the driver.

### Pipelines and native operations

`db.native`, `db.modules`, `db.pipeline()` and `db.pubsub()` retain the
driver's behavior. For a pipeline with `raise_on_error=False`, each failed
entry stays a native exception. Use `translate()` only if you want to classify
one of those entries yourself:

```python
from papilio_redis.exceptions import ResponseError, WrongTypeExc, translate

async with db.pipeline() as pipe:
    pipe.get("catalog:name")
    pipe.type("catalog:name")
    name, kind = await pipe.execute(raise_on_error=False)

if isinstance(name, ResponseError):
    error = translate(name)
    if not isinstance(error, WrongTypeExc):
        raise error
    print(f"Expected a string, found {kind!r}")
```

`translate()` returns unrecognized exceptions unchanged. It does not
alter the pipeline result list or the other entries.

## Dishka

Install the optional extra with `python -m pip install '.[dishka]'`.

```python
from dishka import make_async_container
from papilio_redis import Client
from papilio_redis.dishka import ClientProvider


async def read_label(url: str) -> str | None:
    client = Client.from_url(url, decode_responses=True)
    async with make_async_container(ClientProvider(client, check=True)) as container:
        db = await container.get(Client[str])
        return await db.get("catalog:name")
```

The provider binds the exact binary or text type in `Scope.APP`. A
borrowed client retains its existing owner.
