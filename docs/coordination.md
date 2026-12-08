# Coordination algorithms

## Limit concurrent work

```python
from datetime import timedelta

from papilio_redis.algo import Semaphore

uploads = Semaphore(db, prefix="uploads:v1", limit=5, ttl=timedelta(minutes=2))
permit = await uploads.try_acquire("account:42")
if permit is not None:
    try:
        await upload()
    finally:
        await uploads.release(permit)
```

Construct the semaphore next to the shared client. `limit` is per subject,
so use one common subject if the bound is application-wide. A full
semaphore returns `None` immediately. There is no waiting, polling, or
automatic renewal. The lease uses the primary's clock. Releasing a permit
removes only its own unique member and cannot release a newer permit.
Use matching configuration across workers with live leases.

Acquisition takes one cached script call. Release takes one `ZREM`.
Expired permits are pruned on acquisition, and the key expires when no
leases can still be active. A lease expiring does not stop the original
work, so select a lifetime that covers the protected work. A lost key
through eviction or failover may allow extra admissions. The semaphore
is not a fenced lock.

## Claim a duplicate key once

```python
from datetime import timedelta

from papilio_redis.algo import claim

if await claim(db, f"webhook:v1:{event_id}", ttl=timedelta(minutes=15)):
    await process_event()
```

`claim` uses one native `SET NX PX` command. It returns `False` when the
key already exists and does not change its expiration. A successful claim
is a reservation, not proof that the work finished. An exception while
processing does not undo the claim. Use a distinct key namespace and a
TTL appropriate to the duplicate-delivery window.

## Replay a completed request

```python
from datetime import timedelta
from hashlib import sha256

from papilio_redis.algo import Idempotency, IdempotencyLease, Pending, Replay

requests = Idempotency(
    db,
    prefix="payments:v1",
    lease_ttl=timedelta(seconds=30),
    result_ttl=timedelta(hours=1),
)
state = await requests.begin(request_id, fingerprint=sha256(payload).hexdigest())
match state:
    case IdempotencyLease() as lease:
        result = await perform_work(payload)  # Returns bytes.
        if not await requests.complete(lease, result):
            raise RuntimeError("The idempotency lease expired before completion.")
    case Replay(value):
        result = value
    case Pending(retry_after_ms):
        await report_in_progress(retry_after_ms)
```

Bind this policy to a binary client (`decode_responses=False`) so results
can be arbitrary bytes. A repeated key with a different fingerprint raises
`IdempotencyConflict`. Only the current lease can complete or abandon a
request. A `False` result from `complete()` means that the lease no longer
owns the record and the result was not written. `abandon()` does not undo
any side effects. Call it only when another execution is safe.

Each transition takes one cached script call. Completed records have a
separate TTL and the default result size limit is 64 KiB. No HTTP, polling,
codec, or process-wide registry is involved. A timed-out worker could
still finish external work after its lease expires. Use the external
system's own idempotency or transactional mechanism if that side effect
must not be repeated.

## Reserve a spaced start time

```python
from asyncio import sleep
from datetime import timedelta

from papilio_redis.algo import Pacer

pacer = Pacer(
    db,
    prefix="exports:v1",
    interval=timedelta(seconds=1),
    max_delay=timedelta(seconds=5),
)
slot = await pacer.reserve("account:42")
if slot.allowed:
    await sleep(slot.delay_ms / 1000)
    await start_export()
```

`Pacer` reserves evenly spaced starts with one expiring timestamp per
subject and one cached script call. It does not sleep, enqueue, or run the
work. If the next start falls outside `max_delay`, the reservation is
rejected and `retry_after_ms` says when a new reservation can first fit.
A zero maximum delay allows only starts available immediately. A reserved
but unused slot is not reclaimed. If callers need durable delayed work,
the task system owns scheduling and execution.
