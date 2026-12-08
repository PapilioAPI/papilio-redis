# Rate algorithms

Use one `Client` or `ClusterClient` per application scope. A rate policy
borrows that client. It shares quota across callers using the same prefix,
subject, and policy configuration on the same Redis or Valkey deployment.
It does not own connections, sleep, or add HTTP dependencies.

```python
from datetime import timedelta

from papilio_redis import Client
from papilio_redis.algo import TokenBucket


async def admit_upload(url: str, account_id: str) -> bool:
    async with Client.from_url(url) as db:
        uploads = TokenBucket(
            db, prefix="uploads:v1", rate=60, period=timedelta(minutes=1), burst=10
        )
        decision = await uploads.take(account_id, cost=3)
        return decision.allowed
```

In an application, construct policies alongside the shared client at startup
and use `take()` for each subject. Use a new prefix when changing the
configuration of a policy with live state.

| Policy | Meaning | Example configuration |
| --- | --- | --- |
| `FixedWindow` | Limit all accepted cost until the window opened by the subject's first request expires. Bursts on both sides of that boundary are possible. | `FixedWindow(db, prefix="login:v1", limit=10, period=timedelta(minutes=1))` |
| `SlidingCounter` | Approximate a rolling quota by weighting the previous window's count by how much it overlaps the current interval. | `SlidingCounter(db, prefix="api:v1", limit=300, period=timedelta(minutes=1))` |
| `SlidingLog` | Enforce an exact rolling quota with weighted costs and millisecond resolution. Keep one sorted-set entry per accepted call, not one per unit of cost. | `SlidingLog(db, prefix="login-exact:v1", limit=10, period=timedelta(minutes=1))` |
| `TokenBucket` | Refill continuously at `rate / period` with millisecond resolution. An idle bucket can admit an immediate burst up to `burst`. | `TokenBucket(db, prefix="uploads:v1", rate=60, period=timedelta(minutes=1), burst=10)` |

The individual policies return a `Decision` that includes:

- `allowed` — whether the entire `cost` was consumed.
- `limit` — the window quota, or the token bucket's burst capacity.
- `remaining` — whole units available immediately after the decision.
- `retry_after_ms` — zero for accepted requests. Otherwise, the time until
  the same cost can fit assuming no other activity and an unchanged clock.

Each individual policy accepts positive integer costs up to `limit`, with a
default cost of one. `SlidingLog` waits for enough accumulated weight to expire,
which can be later than the oldest entry's deadline. Prefer a counter when an
exact event log would be large. If you have data from the development-only
unweighted log, give the weighted policy a new prefix. Periods are positive
whole milliseconds. The caller decides how to map a failure to HTTP or to
handle a backend error. Do not retry an ambiguous timeout unless the caller
can tolerate charging quota again.

## Charge several quotas together

```python
from datetime import timedelta

from papilio_redis.algo import FixedQuota, MultiLimit

policy = MultiLimit(
    db,
    prefix="uploads:quotas:v1",
    quotas=[
        FixedQuota(5, timedelta(seconds=1)),
        FixedQuota(1000, timedelta(hours=1)),
    ],
)
result = await policy.take("account:42", cost=2)
```

`MultiLimit` combines up to 16 first-hit fixed quotas for the same subject.
It charges every quota or changes none. `result.remaining` is a tuple in
configuration order. On denial, `retry_after_ms` is the longest wait among
the blocking quotas, assuming no additional activity. All counters fit in
one key, including on Cluster. It does not merge independently created
policies, different subjects, or global quotas on other shards.

## Redis work and network cost

Each policy uses one expiring key per active subject and one atomic
`EVALSHA` after the script is cached. There are no separate network calls
for time, admission, or retry metadata. If the primary returns `NOSCRIPT`,
one `EVAL` executes and caches the script on that primary. No other error
triggers this fallback. The application must grant scripting permissions
for the policy's commands.

| Policy | Commands inside an accepted script | Commands inside a denied script |
| --- | --- | --- |
| `FixedWindow` | `GET` and `SET PX` or `INCRBY` | `GET` and `PTTL` |
| `SlidingCounter` | `GET`, `TIME`, `SET PX` | `GET`, `TIME` |
| `TokenBucket` | `GET`, `TIME`, `SET PX` | `GET`, `TIME` |
| `SlidingLog` | `TIME`, expired-entry cleanup, at most two edge reads, `ZADD`, `PEXPIREAT` | `TIME`, expired-entry cleanup, edge reads, and a binary search when the oldest entry alone cannot free enough quota |
| `MultiLimit` | `GET`, `TIME`, `SET PXAT` | `GET`, `TIME` |

Denied requests do not consume quota or extend expiry. `SlidingLog` may
remove expired entries while making the decision. Lua is shipped under
`_internal/_lua/` and loaded once when the Python module is imported. The
normal request path does not read files, poll, or perform capability discovery.

The guarantee applies to one primary at a time. Cluster redirects and the
application's driver retry configuration can add network round trips. Lost
quota keys due to eviction or failover may admit more work. This is not a
billing counter or a strict cross-region accounting mechanism.
