# HookRelay

[![CI](https://github.com/pradeepkr93m/hookrelay/actions/workflows/ci.yml/badge.svg)](https://github.com/pradeepkr93m/hookrelay/actions/workflows/ci.yml)

A self-hosted webhook delivery service in Node.js and TypeScript. You POST an event and HookRelay
fans it out to every subscribed endpoint. Each delivery is signed with HMAC-SHA256 and a timestamp.
Failures are retried with exponential backoff and jitter. A slow or failing receiver gets rate
limited and circuit-broken. When attempts run out, the delivery lands in a dead-letter queue. From
there you can replay it alone or in bulk. Every attempt is logged and shown in a React dashboard.

**The goal is at-least-once delivery with no loss**, even when workers are killed mid-request or
the Redis queue is wiped. A chaos script tests that goal directly against unreliable receivers.
[Measured result](#measured-results): 10,000 of 10,000 deliveries arrived. That held through 19
worker `SIGKILL`s and a Redis `FLUSHDB` that wiped 4,070 queued jobs.

Built with BullMQ + Redis (scheduling), PostgreSQL (source of truth), Fastify, React and
Prometheus metrics. Runs with `docker compose up`.

<!--
  SCREENSHOT / GIF PLACEHOLDER
  1. docker compose up --build, then run the chaos script (see "Run the chaos test") so there is data.
  2. Open http://localhost:3000, enter API key `dev-api-key`.
  3. Capture: docs/img/endpoints.png (Endpoints tab while the "outage" endpoint shows circuit "open"),
     docs/img/timeline.png (a very-flaky delivery: Deliveries → click a row with many attempts),
     docs/img/replay.gif (Dead letters → Replay all, ~10 s; e.g. with Kap or `ffmpeg -f avfoundation`).
  4. Replace this comment with:
     ![Endpoints](docs/img/endpoints.png)
     ![Attempt timeline](docs/img/timeline.png)
-->

## Contents

- [Quick start](#quick-start)
- [Architecture](#architecture)
- [How delivery works](#how-delivery-works)
- [Verifying webhooks (receiver side)](#verifying-webhooks-receiver-side)
- [API](#api)
- [Configuration](#configuration)
- [Measured results](#measured-results)
- [Trade-offs and limits](#trade-offs-and-limits)
- [Development](#development)

## Quick start

```bash
docker compose up --build
```

This starts Postgres 17, Redis 7 (AOF on, `noeviction`), the API with the dashboard on
`http://localhost:3000`, and two worker replicas. The default API key is `dev-api-key`; set
`HOOKRELAY_API_KEY` to change it.

```bash
# 1. Register an endpoint (the response includes its signing secret)
curl -s localhost:3000/v1/endpoints -H 'authorization: Bearer dev-api-key' -H 'content-type: application/json' \
  -d '{"url":"https://example.com/webhooks","event_types":["payment.*"],"max_attempts":8,"rate_limit_per_sec":20}'

# 2. Publish an event (Idempotency-Key makes a retried publish safe)
curl -s localhost:3000/v1/events -H 'authorization: Bearer dev-api-key' -H 'content-type: application/json' \
  -H 'idempotency-key: pay_123-captured' -d '{"type":"payment.captured","payload":{"id":"pay_123","amount":4200}}'

# 3. Watch it in the dashboard, or:
curl -s 'localhost:3000/v1/deliveries?status=dead' -H 'authorization: Bearer dev-api-key'
```

Prometheus metrics: `GET /metrics` on the API (ingest side). Each worker serves its own on
`:9465/metrics`.

## Architecture

```mermaid
flowchart LR
    P[Producer] -- "POST /v1/events" --> API
    subgraph HookRelay
        API[API + dashboard<br/>Fastify]
        PG[(PostgreSQL<br/>endpoints, events,<br/>deliveries, attempts)]
        R[(Redis<br/>BullMQ schedule,<br/>rate-limit buckets,<br/>circuit breakers)]
        W1[Worker 1]
        W2[Worker n]
        REC[Reconciler<br/>runs in a worker,<br/>Redis lock]
    end
    API -- "1. one tx: event + delivery rows" --> PG
    API -- "2. enqueue (after commit)" --> R
    R -- jobs --> W1 & W2
    W1 & W2 -- "lease, attempt log, state" --> PG
    W1 & W2 -- "token bucket, breaker (Lua)" --> R
    W1 & W2 -- "signed POST" --> E1[Receiver A]
    W1 & W2 -- "signed POST" --> E2[Receiver B]
    REC -- "overdue pending / expired lease" --> PG
    REC -- "re-enqueue (idempotent job id)" --> R
    D[Operator] -- "dashboard, replay" --> API
    M[Prometheus] -. scrape .-> API & W1 & W2
```

Delivery state lives in Postgres. Redis holds only the *schedule*, and the reconciler can rebuild
that from Postgres.

```mermaid
stateDiagram-v2
    [*] --> pending: event ingested
    pending --> delivering: worker claims lease
    pending --> pending: rate-limited / breaker open / disabled (no attempt used)
    delivering --> succeeded: 2xx
    delivering --> pending: non-2xx, timeout, network error (attempts < max) → backoff
    delivering --> dead: attempts == max (dead-letter queue)
    delivering --> delivering: lease expired (worker died) → reclaimed
    succeeded --> pending: replay
    dead --> pending: replay (fresh attempt budget)
```

## How delivery works

**Ingest (transactional outbox, no separate outbox table).** `POST /v1/events` inserts the event and
one `deliveries` row per matching endpoint in a single transaction. BullMQ jobs are added after
commit. The process can die between commit and enqueue, or Redis can be down. Either way the rows
stay `pending` and the reconciler enqueues them. Idempotency keys (body field or
`Idempotency-Key` header) return the original event instead of creating a second one.
Subscriptions are exact types, prefixes (`payment.*`) or `*`.

**One job per delivery round, decisions from Postgres.** The job id is `<deliveryId>.r<replayCount>`,
so the same job can be enqueued twice without harm: by the API, the reconciler, or a replay racing
a retry. A worker *claims* the delivery with a conditional `UPDATE` that sets a lease. The lease
is the delivery timeout + 5 s, and the request's `AbortSignal` bounds the whole attempt. Only one
worker can win the claim. If the worker dies, the lease expires and the delivery is claimed again.
Retries move the *same* job back to BullMQ's delayed set (`moveToDelayed`). A new job is never
created for a retry.

**Signing.** Every attempt sends:

```
hookrelay-signature:   t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>
hookrelay-delivery-id: <uuid, stable across retries and replays: dedupe on this>
hookrelay-event-id, hookrelay-event-type, hookrelay-attempt
```

The body bytes are identical on every attempt. The timestamp is fresh on each attempt, so a retry
an hour later still passes a 5-minute replay window. The timestamp is inside the HMAC, so an
attacker cannot refresh an old capture. Secret rotation is supported:
`POST /v1/endpoints/:id/rotate-secret`, and the verifier accepts a list of secrets.

**Retries: exponential backoff with equal jitter.** After the n-th failed attempt the next attempt
waits `ceiling/2 + random(0, ceiling/2)`, where `ceiling = min(RETRY_MAX_MS, RETRY_BASE_MS · 2^(n-1))`.
The guaranteed minimum keeps a failing receiver from being hammered. The jitter spreads a burst of
failures across the window, so they don't come back as a thundering herd. `Retry-After` on
429/503 is honoured, but never shorter than the backoff and never above the cap. Non-2xx responses,
timeouts, resets and redirects all count as failures. With the defaults (base 5 s, cap 1 h,
8 attempts) the worst-case span before dead-lettering is 10 m 35 s. A unit test asserts this.

**Dead-letter queue and replay.** A delivery that hits `max_attempts` becomes `dead`. The DLQ is
`GET /v1/deliveries?status=dead`. Replay resets the attempt budget, increments `replay_count`, and
keeps the full attempt history, with each attempt tagged by round. Replay works for one delivery
or in bulk (by ids, endpoint or time range, `FOR UPDATE SKIP LOCKED`). A delivery that is still
in flight can't be replayed: that returns 409. Receivers see the same `hookrelay-delivery-id`
again.

**Per-endpoint rate limiting.** A Redis token bucket, written as a Lua script that reads Redis
`TIME` so worker clock skew doesn't matter. The bucket holds 1 s of burst at the endpoint's
`rate_limit_per_sec`. A rate-limited delivery is postponed until the next token. **Postponing
doesn't use an attempt.**

**Per-endpoint circuit breaker.** Also Lua, with three states: closed, open, half-open.

- **Closed → open:** the failure rate reaches `BREAKER_FAILURE_RATE` (default 50%), with at least
  `BREAKER_MIN_REQUESTS` attempts in a `BREAKER_WINDOW_MS` tumbling window.
- **Open → half-open:** after `BREAKER_COOLDOWN_MS`, exactly one probe is let through. The probe is
  guarded by a probe lease.
- **Probe result:** success closes the breaker; failure re-opens it.

While the breaker is open, deliveries wait *without using attempts*. So an outage doesn't push
every in-flight delivery into the DLQ, and the backlog drains once the receiver recovers. The first
version tripped on 5 *consecutive* failures. [The chaos run showed that this flaps](#what-the-runs-changed)
for receivers that are merely degraded, so the trigger is now a failure rate.

**Reconciler.** Every `RECONCILE_INTERVAL_MS`, one worker takes a Redis lock. It then re-enqueues
deliveries that are `pending` and more than `RECONCILE_GRACE_MS` overdue, or `delivering` with an
expired lease. Deterministic job ids make this a no-op for deliveries whose job still exists. This
is what turns "Redis lost my queue" into a short delay instead of lost webhooks.

**Metrics** (`hookrelay_*`):

- Counters: `events_ingested_total`, `deliveries_created_total`, `delivery_attempts_total{outcome}`,
  `deliveries_dead_lettered_total`, `delivery_deferrals_total{reason}`,
  `circuit_breaker_opened_total`, `reconciler_reenqueued_total`, `replays_total{mode}`.
- Histograms: `delivery_attempt_duration_seconds` and `delivery_end_to_end_seconds`.
- Default Node process metrics.

## Verifying webhooks (receiver side)

The verification helper is its own zero-dependency package: [`packages/verify`](packages/verify)
(`@hookrelay/verify`).

```ts
import { verify, WebhookVerificationError } from '@hookrelay/verify';

app.post('/webhooks', express.raw({ type: '*/*' }), (req, res) => {
  try {
    verify(req.body, req.headers['hookrelay-signature'], process.env.HOOKRELAY_SECRET!); // 300 s tolerance
  } catch (e) {
    if (e instanceof WebhookVerificationError) return res.status(400).send(e.code);
    throw e;
  }
  // at-least-once: make the handler idempotent on req.headers['hookrelay-delivery-id']
  res.sendStatus(204);
});
```

It uses `timingSafeEqual`, checks the timestamp tolerance in both directions, accepts multiple
`v1=` signatures and multiple secrets (for rotation), and ignores unknown schemes. It is built to
be published (`npm publish -w @hookrelay/verify`) but has not been published yet.

## API

All `/v1` routes need `Authorization: Bearer $API_KEY`.

| Method | Path | |
|---|---|---|
| POST | `/v1/endpoints` | `{url, description?, event_types?, max_attempts?, rate_limit_per_sec?}` → endpoint incl. `secret` |
| GET | `/v1/endpoints` | list with pending/succeeded/dead counts and live breaker state |
| GET / PATCH / DELETE | `/v1/endpoints/:id` | GET includes secret and retry-schedule bounds; PATCH can `enabled: false` (deliveries wait, not fail) |
| POST | `/v1/endpoints/:id/rotate-secret` | new secret |
| POST | `/v1/events` | `{type, payload, idempotency_key?}` → 202 with delivery ids (200 + `duplicate: true` on a repeated key) |
| GET | `/v1/deliveries` | filters `status`, `endpoint_id`, `event_type`, `before` (cursor), `limit` |
| GET | `/v1/deliveries/:id` | delivery + event + every attempt (status, duration, error, 1 KB of response body, next retry) |
| POST | `/v1/deliveries/:id/replay` | replay one succeeded/dead delivery |
| POST | `/v1/deliveries/replay` | bulk: `{status: "dead"\|"succeeded", ids?, endpoint_id?, since?, limit?}` |
| GET | `/v1/stats` | delivery counts by status + BullMQ queue counts |
| GET | `/healthz`, `/readyz`, `/metrics` | liveness, readiness (DB + Redis), Prometheus |

## Configuration

| Env | Default | |
|---|---|---|
| `DATABASE_URL`, `REDIS_URL` | localhost | |
| `API_KEY` | empty (auth off) | Compose sets `dev-api-key` |
| `PORT` / `WORKER_METRICS_PORT` | 3000 / 9465 | |
| `DEFAULT_MAX_ATTEMPTS` | 8 | per endpoint, 1–50 |
| `RETRY_BASE_MS` / `RETRY_MAX_MS` | 5000 / 3600000 | backoff base and cap |
| `DELIVERY_TIMEOUT_MS` | 10000 | whole request incl. body |
| `DEFAULT_RATE_LIMIT_PER_SEC` | 50 | per endpoint |
| `BREAKER_FAILURE_RATE` / `BREAKER_MIN_REQUESTS` / `BREAKER_WINDOW_MS` / `BREAKER_COOLDOWN_MS` | 0.5 / 20 / 10000 / 30000 | |
| `WORKER_CONCURRENCY` | 50 | in-flight HTTP requests per worker process |
| `DB_POOL_MAX` | 20 | Postgres connections per process (independent of concurrency) |
| `RECONCILE_INTERVAL_MS` / `RECONCILE_GRACE_MS` | 10000 / 15000 | |

## Measured results

The chaos tool (`tools/chaos`) does four things:

1. Starts a receiver with five endpoints, each with its own failure profile (below).
2. Publishes 2,000 events at 200/s. Every event goes to all 5 endpoints, so that's 10,000 deliveries.
3. Optionally `SIGKILL`s worker processes and wipes Redis during the run.
4. Waits for every delivery to settle, replays the DLQ once, and then **audits**: every delivery id
   the API returned must have been *processed* by the receiver, with a valid signature.

The five failure profiles:

| Profile | Behaviour |
|---|---|
| mostly-ok | 10% HTTP 500 |
| flaky | 20% 500; 5% 429 with `Retry-After: 1`; 5% connection reset; 5% processed, then the response arrives after the timeout |
| very-flaky | 50% failures (500, 502 or reset) |
| outage | 100% 503 for the first 25 s, then healthy |
| slow | 50–400 ms latency; 3% processed, then the response arrives after the timeout |

Environment: Apple M5 laptop, Postgres/Redis/API/3 workers as **local processes (not Docker)**,
receiver on the same machine, test timings (`RETRY_BASE_MS=500`, `DELIVERY_TIMEOUT_MS=1500`,
`BREAKER_COOLDOWN_MS=5000`, 15 max attempts). Full settings and raw JSON:
[`docs/results`](docs/results). These are correctness numbers, not production throughput numbers.

| | Flaky receivers only | + worker `SIGKILL` every 8 s + Redis `FLUSHDB` at t=20 s |
|---|---|---|
| Deliveries expected | 10,000 | 10,000 |
| **Lost** | **0** | **0** |
| Delivered on first pass | 10,000 | 10,000 |
| Dead-lettered | 0 | 0 |
| Bad signatures seen by receiver | 0 | 0 |
| Worker kills / jobs wiped from Redis | 0 / 0 | 19 / 4,070 (`active` 27 + `delayed` 4,043) |
| HTTP requests per delivery | 1.34 | 1.34 |
| Duplicate processing at receiver | 215 (2.15%) | 245 (2.45%) |
| Ingest | 200 events/s, 0 errors | 200 events/s, 0 errors |
| End-to-end p50 / p95 / p99 | 334 ms / 24.3 s / 27.0 s | 337 ms / 63.5 s / 68.5 s |
| Time to settle all 10,000 | 62.6 s | 156.8 s |

Per endpoint, from Postgres (`completed_at − created_at`, flaky-receivers run):

| Endpoint | Attempts / delivery | p50 | p95 |
|---|---|---|---|
| mostly-ok | 1.11 | 2 ms | 386 ms |
| slow | 1.03 | 232 ms | 395 ms |
| flaky | 1.56 | 2 ms | 2.6 s |
| very-flaky | 1.98 | 10.6 s | 19.4 s |
| outage | 1.02 | 21.7 s | 26.6 s |

How to read this:

- **Duplicates are the expected cost of at-least-once.** They come from the profiles where the
  receiver did the work but answered after the timeout. HookRelay can't tell that apart from a
  failure, so it retries. That's why receivers should dedupe on `hookrelay-delivery-id`.
- **The breaker held deliveries back during the outage.** The outage endpoint was down for 25 s
  while 2,000 deliveries came due, yet it averaged 1.02 attempts per delivery. That's roughly 40
  failed requests in total: the rest waited for the breaker instead of retrying into a dead
  receiver. Its high latency is the outage itself, not retry overhead.
- **The very-flaky endpoint is slow on purpose.** It fails about 50% of the time, which is right at
  the breaker threshold, so the breaker keeps holding its deliveries back.

### What the runs changed

The runs found two real problems, and both are fixed:

1. **Postgres connection exhaustion.** The pool size was derived from worker concurrency (55
   connections per process). Four processes went past Postgres' 100-connection limit, which caused
   11 ingest 500s and crash-looped respawned workers. That run still lost nothing: the 500'd events
   were never committed, so the producer saw an error. The pool is now sized separately
   (`DB_POOL_MAX`, default 20), because a delivery holds a connection only for its queries, never
   while it waits on the receiver. With the fix, the same run had 0 ingest errors.
   ([before](docs/results/before-pool-fix-chaos.json))
2. **The consecutive-failure breaker flapped.** With 50 concurrent requests per worker, a merely
   degraded endpoint (35% failures) produces 5 failures in a row by chance, over and over. Switching
   to a windowed failure rate changed the baseline run as follows
   ([before](docs/results/before-consecutive-failure-breaker-per-endpoint.txt)):

   | | Before | After |
   |---|---|---|
   | flaky endpoint p50 / p95 | 11.4 s / 28.6 s | 2 ms / 2.6 s |
   | overall p50 | 6.6 s | 334 ms |
   | time to settle | 129 s | 63 s |

### Run the chaos test yourself

Against Docker Compose (the worker reaches your machine through `host.docker.internal`):

```bash
RETRY_BASE_MS=500 RETRY_MAX_MS=8000 DELIVERY_TIMEOUT_MS=1500 BREAKER_COOLDOWN_MS=5000 docker compose up -d --build --wait
npm ci && npm run build
node tools/chaos/dist/index.js --api http://localhost:3000 --receiver-host host.docker.internal --timeout-ms 1500
# chaos while it runs, from another terminal:
docker compose kill -s SIGKILL worker; docker compose up -d worker
docker compose exec redis redis-cli FLUSHDB
```

Or, with local Postgres/Redis, let the script spawn and kill workers itself:

```bash
node tools/chaos/dist/index.js --api http://localhost:3000 --worker-cmd "node apps/server/dist/worker-main.js" \
  --workers 3 --kill-every 8 --flush-redis-at 20 --redis redis://localhost:6379 --timeout-ms 1500
```

The script exits non-zero if any delivery is lost, and writes `results/chaos-<id>.json`.

## Trade-offs and limits

- **At-least-once, not exactly-once.** Exactly-once delivery over HTTP to a third party isn't
  achievable. HookRelay gives receivers a stable delivery id to dedupe on. The measured duplicate
  rate under these hostile receivers was 2–2.5%.
- **Ordering is not guaranteed.** Retries, jitter and parallel workers reorder deliveries. Per-endpoint
  FIFO would need a partitioned queue and head-of-line blocking. Receivers should use the event's
  `created_at` or their own versioning.
- **Postgres is the bottleneck by design.** It is written to on every attempt: a claim, an attempt
  row, and a state update. That buys durability and a full audit log. It costs write volume, so at
  high volume `delivery_attempts` should be partitioned by time and pruned.
- **Redis must not evict.** BullMQ needs `noeviction` (set in Compose). AOF narrows the loss window
  on restart, and the reconciler closes it. Recovery isn't instant, though: in the wipe run the
  p95 rose from 24 s to 64 s while the reconciler rebuilt the schedule. It rebuilds up to 1,000
  deliveries per tick.
- **The breaker only works with traffic.** It needs `BREAKER_MIN_REQUESTS` in a window, so a
  low-traffic endpoint is protected by backoff alone. This is deliberate: a few failures shouldn't
  stall a quiet endpoint. The trade-off is that a 50%-failing receiver gets held back hard, as the
  very-flaky profile shows.
- **Deliveries don't expire.** A delivery held back by an open breaker or a disabled endpoint waits
  indefinitely without using attempts. A max-age setting (e.g. 3 days, as hosted providers do) is
  the obvious next step.
- **Tumbling windows** for the breaker and a 1-second token bucket keep the Lua small. They are not
  sliding windows, so behaviour at window edges is approximate.
- **No SSRF guard yet.** Endpoint URLs are only checked for http(s). A multi-tenant deployment must
  block private and link-local address ranges at connect time. This is single-tenant and
  admin-only for now.
- **One API key, no tenants.** This is a self-hosted relay for one producer, not a multi-tenant SaaS.
- **The secret is stored in plaintext** in Postgres. HMAC needs the raw secret, so hashing isn't
  possible, but encryption at rest (KMS / envelope) would be the next step.

## Development

```bash
npm install
npm run build
# Tests need Postgres + Redis; point them anywhere:
TEST_DATABASE_URL=postgres://hookrelay:hookrelay@localhost:5432/hookrelay_test \
TEST_REDIS_URL=redis://localhost:6379/15 npm test
npm run typecheck
```

- `packages/verify`: signing and verification (15 tests).
- `apps/server`: API, worker, reconciler, migrations. It has 25 tests: retry-schedule unit tests,
  plus integration tests against real Postgres and Redis for signing, retries, timeouts and resets,
  the DLQ, single and bulk replay, idempotency, subscriptions, the breaker, rate limiting and the
  reconciler.
- `apps/dashboard`: React + Vite (`npm run dev -w @hookrelay/dashboard` proxies `/v1` to `:3000`).
- `tools/chaos`: the load and chaos tool above.

CI (GitHub Actions) has two jobs. The first runs build, typecheck and tests against Postgres and
Redis service containers. The second runs `docker compose up --build --wait` and a 300-event chaos
run against the containers.

## License

MIT
