# Changelog

## Unreleased

Use Redis and Valkey clients, typed stores and atomic server-side algorithms.

## Earlier releases


## 0.1.0

- Add typed async clients for Redis and Valkey, including native Cluster
  and Sentinel connections, pool ownership, raw commands and Lua.
- Add the optional APP-scoped Dishka client provider.
- Expose native driver errors and automatically classify supported generic
  server responses on Papilio client operations.
- Add atomic token bucket, fixed window, and sliding counter rate policies
  with one cached script call per admission decision on Redis and Valkey.
- Add exact rolling quotas, multi-quota admission, expiring semaphores, and
  a one-command deduplication claim. Import algorithms from `papilio_redis.algo`.
- Add weighted exact sliding quotas, lease-based idempotency with binary
  result replay, and bounded non-blocking pacing reservations.
- Set up the typed package, bilingual README, and contributor checks.
- Add independent live checks for the shared Redis and Valkey command and
  scripting contracts.
- Add typed native stores with slotted dataclass models, optional JSON
  codecs, consumer group operations, and independent module checks.
