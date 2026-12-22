# Measured chaos runs

Raw output of `tools/chaos` runs quoted in the main README. Every number in the README comes from
these files.

| File | Run |
|---|---|
| `baseline-flaky-receivers.json`, `baseline-per-endpoint.txt` | Flaky receivers only, current code |
| `chaos-kills-and-redis-wipe.json`, `chaos-per-endpoint.txt` | Flaky receivers + worker SIGKILL every 8 s + Redis `FLUSHDB` at t=20 s, current code |
| `before-consecutive-failure-breaker*.{json,txt}` | Baseline with the first breaker design (5 consecutive failures), replaced |
| `before-pool-fix-chaos.json` | First full chaos run, before the Postgres pool fix (11 ingest 500s from `too many clients`) |

Environment: Apple M5 (10 cores, 16 GB), macOS, Node 24, PostgreSQL 17 and Redis 7 running as local
processes (not Docker), API + 3 worker processes (`WORKER_CONCURRENCY=50`, `DB_POOL_MAX=20`).
Server settings: `RETRY_BASE_MS=500 RETRY_MAX_MS=8000 DELIVERY_TIMEOUT_MS=1500 BREAKER_COOLDOWN_MS=5000
RECONCILE_INTERVAL_MS=5000 RECONCILE_GRACE_MS=10000`; endpoints `max_attempts=15`, `rate_limit_per_sec=500`.
The receiver is on the same machine, so network latency is ~0 and these are not production throughput numbers.
