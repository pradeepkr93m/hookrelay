import { DELIVERY_ID_HEADER, EVENT_ID_HEADER, SIGNATURE_HEADER, verify } from '@hookrelay/verify';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { jobId } from '../src/queue.js';
import { reconcileOnce } from '../src/worker.js';
import { deliveryStatus, type Harness, resetDatabase, startHarness, waitFor, waitForStatus } from './harness.js';

let h: Harness;

beforeAll(async () => {
  await resetDatabase();
  h = await startHarness();
});
afterAll(async () => {
  await h?.close();
});

async function endpoint(path: string, extra: Record<string, unknown> = {}) {
  const res = await h.api('POST', '/v1/endpoints', { url: `${h.receiver.base}${path}`, ...extra });
  expect(res.status).toBe(201);
  return res.body as { id: string; secret: string };
}

async function event(type: string, payload: unknown = { n: 1 }, idempotency_key?: string) {
  const res = await h.api('POST', '/v1/events', { type, payload, idempotency_key });
  expect([200, 202]).toContain(res.status);
  return res.body as { id: string; duplicate: boolean; deliveries: Array<{ id: string; endpoint_id: string }> };
}

describe('auth', () => {
  it('rejects requests without the API key', async () => {
    const res = await h.app.inject({ method: 'GET', url: '/v1/endpoints' });
    expect(res.statusCode).toBe(401);
  });
});

describe('signing', () => {
  it('delivers a signed payload that the verify helper accepts, with stable ids', async () => {
    const ep = await endpoint('/sign', { event_types: ['payment.captured'] });
    const ev = await event('payment.captured', { amount: 4200, currency: 'EUR' });
    const id = ev.deliveries.find((d) => d.endpoint_id === ep.id)!.id;
    await waitForStatus(h, id, 'succeeded');

    const [req] = h.receiver.at('/sign');
    expect(req).toBeDefined();
    expect(() => verify(req!.body, req!.headers[SIGNATURE_HEADER], ep.secret)).not.toThrow();
    expect(() => verify(req!.body, req!.headers[SIGNATURE_HEADER], 'wrong-secret')).toThrow();
    expect(req!.headers[DELIVERY_ID_HEADER]).toBe(id);
    expect(req!.headers[EVENT_ID_HEADER]).toBe(ev.id);
    expect(JSON.parse(req!.body)).toMatchObject({ id: ev.id, type: 'payment.captured', data: { amount: 4200, currency: 'EUR' } });
  });

  it('re-signs every attempt with a fresh timestamp over identical bytes', async () => {
    h.receiver.on('/resign', (_r, res, nth) => res.writeHead(nth < 3 ? 500 : 200).end());
    const ep = await endpoint('/resign', { event_types: ['resign.test'] });
    const ev = await event('resign.test');
    await waitForStatus(h, ev.deliveries[0]!.id, 'succeeded');
    const reqs = h.receiver.at('/resign');
    expect(reqs).toHaveLength(3);
    expect(new Set(reqs.map((r) => r.body)).size).toBe(1);
    for (const r of reqs) expect(() => verify(r.body, r.headers[SIGNATURE_HEADER], ep.secret)).not.toThrow();
  });
});

describe('subscriptions and idempotency', () => {
  it('fans out only to matching endpoints (exact, prefix, wildcard)', async () => {
    const exact = await endpoint('/sub-exact', { event_types: ['refund.created'] });
    const prefix = await endpoint('/sub-prefix', { event_types: ['refund.*'] });
    const other = await endpoint('/sub-other', { event_types: ['payout.*'] });
    const ev = await event('refund.created');
    const targets = ev.deliveries.map((d) => d.endpoint_id);
    expect(targets).toContain(exact.id);
    expect(targets).toContain(prefix.id);
    expect(targets).not.toContain(other.id);
  });

  it('returns the original event for a repeated idempotency key and does not deliver twice', async () => {
    await endpoint('/idem', { event_types: ['idem.test'] });
    const a = await event('idem.test', { v: 1 }, 'order-42');
    const b = await event('idem.test', { v: 2 }, 'order-42');
    expect(b.duplicate).toBe(true);
    expect(b.id).toBe(a.id);
    expect(b.deliveries.map((d) => d.id)).toEqual(a.deliveries.map((d) => d.id));
    await waitForStatus(h, a.deliveries[0]!.id, 'succeeded');
    await new Promise((r) => setTimeout(r, 200));
    expect(h.receiver.at('/idem')).toHaveLength(1);
  });
});

describe('retries', () => {
  it('retries failures with exponential backoff and jitter until success', async () => {
    h.receiver.on('/flaky', (_r, res, nth) => res.writeHead(nth <= 3 ? 503 : 200).end());
    await endpoint('/flaky', { event_types: ['flaky.test'], max_attempts: 6 });
    const ev = await event('flaky.test');
    const id = ev.deliveries[0]!.id;
    const d = await waitForStatus(h, id, 'succeeded');
    expect(d.total_attempts).toBe(4);

    // Gaps between attempts must respect the policy (base 40ms, equal jitter): gap n in [40*2^(n-1)/2, ...].
    const at = h.receiver.at('/flaky').map((r) => r.at);
    for (let n = 1; n < at.length; n++) {
      const minGap = (40 * 2 ** (n - 1)) / 2;
      expect(at[n]! - at[n - 1]!).toBeGreaterThanOrEqual(minGap - 5);
    }
    const detail = (await h.api('GET', `/v1/deliveries/${id}`)).body;
    expect(detail.attempts.map((a: { outcome: string }) => a.outcome)).toEqual(['http_error', 'http_error', 'http_error', 'success']);
    expect(detail.attempts[0].status_code).toBe(503);
    expect(detail.attempts[0].next_retry_at).not.toBeNull();
  });

  it('treats timeouts and connection resets as retryable failures', async () => {
    h.receiver.on('/timeout', (_r, res, nth) => {
      if (nth === 1) setTimeout(() => res.writeHead(200).end(), 1500); // longer than DELIVERY_TIMEOUT_MS
      else if (nth === 2) res.socket?.destroy();
      else res.writeHead(204).end();
    });
    await endpoint('/timeout', { event_types: ['timeout.test'] });
    const ev = await event('timeout.test');
    const id = ev.deliveries[0]!.id;
    await waitForStatus(h, id, 'succeeded');
    const detail = (await h.api('GET', `/v1/deliveries/${id}`)).body;
    expect(detail.attempts.map((a: { outcome: string }) => a.outcome)).toEqual(['timeout', 'network_error', 'success']);
  });
});

describe('dead-letter queue and replay', () => {
  it('dead-letters after max attempts', async () => {
    h.receiver.on('/dead', (_r, res) => res.writeHead(500).end('boom'));
    const ep = await endpoint('/dead', { event_types: ['dead.test'], max_attempts: 3 });
        const before = (await h.metrics.registry.getSingleMetric('hookrelay_deliveries_dead_lettered_total')!.get()).values[0]?.value ?? 0;
    const ev = await event('dead.test');
    const id = ev.deliveries[0]!.id;
    const d = await waitForStatus(h, id, 'dead');
    expect(d.attempt_count).toBe(3);
    expect(h.receiver.at('/dead')).toHaveLength(3);
    const after = (await h.metrics.registry.getSingleMetric('hookrelay_deliveries_dead_lettered_total')!.get()).values[0]?.value ?? 0;
    expect(after - before).toBe(1);

    const dlq = (await h.api('GET', `/v1/deliveries?status=dead&endpoint_id=${ep.id}`)).body;
    expect(dlq.data.map((x: { id: string }) => x.id)).toEqual([id]);
    const detail = (await h.api('GET', `/v1/deliveries/${id}`)).body;
    expect(detail.last_status_code).toBe(500);
    expect(detail.attempts[2].response_snippet).toBe('boom');
  });

  it('replays a dead delivery with a fresh attempt budget and the same delivery id', async () => {
    let healthy = false;
    h.receiver.on('/replay', (_r, res) => res.writeHead(healthy ? 200 : 500).end());
    await endpoint('/replay', { event_types: ['replay.test'], max_attempts: 2 });
    const ev = await event('replay.test');
    const id = ev.deliveries[0]!.id;
    await waitForStatus(h, id, 'dead');

    healthy = true;
    // Let the breaker's cooldown pass so the probe is allowed straight away.
    await new Promise((r) => setTimeout(r, 650));
    const res = await h.api('POST', `/v1/deliveries/${id}/replay`);
    expect(res.status).toBe(202);
    expect(res.body.replay_count).toBe(1);
    const d = await waitForStatus(h, id, 'succeeded');
    expect(d).toMatchObject({ attempt_count: 1, total_attempts: 3, replay_count: 1 });

    const reqs = h.receiver.at('/replay');
    expect(reqs.at(-1)!.headers['hookrelay-delivery-id']).toBe(id);
    const detail = (await h.api('GET', `/v1/deliveries/${id}`)).body;
    expect(detail.attempts.map((a: { round: number }) => a.round)).toEqual([0, 0, 1]);
  });

  it('refuses to replay a delivery that is still in progress', async () => {
    h.receiver.on('/inflight', (_r, res) => res.writeHead(500).end());
    await endpoint('/inflight', { event_types: ['inflight.test'], max_attempts: 10 });
    const ev = await event('inflight.test');
    const res = await h.api('POST', `/v1/deliveries/${ev.deliveries[0]!.id}/replay`);
    expect(res.status).toBe(409);
  });

  it('bulk-replays the DLQ for an endpoint', async () => {
    let healthy = false;
    h.receiver.on('/bulk', (_r, res) => res.writeHead(healthy ? 200 : 500).end());
    const ep = await endpoint('/bulk', { event_types: ['bulk.test'], max_attempts: 1 });
    const ids: string[] = [];
    for (let i = 0; i < 10; i++) ids.push((await event('bulk.test', { i })).deliveries[0]!.id);
    await waitFor(async () => {
      const { rows } = await h.ctx.db.query(`SELECT count(*) AS n FROM deliveries WHERE endpoint_id = $1 AND status = 'dead'`, [ep.id]);
      return rows[0].n === 10;
    }, 15_000, 'ten dead deliveries');

    healthy = true;
    await h.ctx.redis.del(`hookrelay:cb:{${ep.id}}`); // operator reset of the breaker, as after fixing the receiver
    const res = await h.api('POST', '/v1/deliveries/replay', { status: 'dead', endpoint_id: ep.id });
    expect(res.status).toBe(202);
    expect(res.body.replayed).toBe(10);
    for (const id of ids) await waitForStatus(h, id, 'succeeded');
    // Second bulk replay of the DLQ finds nothing.
    expect((await h.api('POST', '/v1/deliveries/replay', { status: 'dead', endpoint_id: ep.id })).body.replayed).toBe(0);
  });
});

describe('circuit breaker and rate limiting', () => {
  it('opens when the failure rate trips and defers without consuming attempts', async () => {
    let healthy = false;
    h.receiver.on('/breaker', (_r, res) => res.writeHead(healthy ? 200 : 500).end());
    const ep = await endpoint('/breaker', { event_types: ['breaker.test'], max_attempts: 20 });
    const ids: string[] = [];
    for (let i = 0; i < 8; i++) ids.push((await event('breaker.test', { i })).deliveries[0]!.id);

    await waitFor(async () => (await h.api('GET', `/v1/endpoints/${ep.id}`)).body.circuit.state === 'open' || undefined, 5000, 'breaker open');
    const hitsWhileOpen = h.receiver.at('/breaker').length;
    await new Promise((r) => setTimeout(r, 300)); // inside the 600ms cooldown
    expect(h.receiver.at('/breaker').length).toBe(hitsWhileOpen);

    healthy = true;
    for (const id of ids) await waitForStatus(h, id, 'succeeded');
    const totals = await Promise.all(ids.map((id) => deliveryStatus(h, id)));
    const attempts = totals.reduce((s, d) => s + d.total_attempts, 0);
    // Without a breaker each of the 8 deliveries would keep failing on its own schedule; with it,
    // only the threshold failures + failed probes are spent, then each delivery succeeds once.
    expect(attempts).toBeLessThan(8 + 3 + 6);
    expect((await h.api('GET', `/v1/endpoints/${ep.id}`)).body.circuit.state).toBe('closed');
  });

  it('stays closed for a degraded endpoint whose failure rate is below the threshold', async () => {
    h.receiver.on('/degraded', (_r, res, nth) => res.writeHead(nth % 3 === 0 ? 500 : 200).end()); // ~33% failures
    const ep = await endpoint('/degraded', { event_types: ['degraded.test'] });
    const ids: string[] = [];
    for (let i = 0; i < 12; i++) ids.push((await event('degraded.test', { i })).deliveries[0]!.id);
    for (const id of ids) await waitForStatus(h, id, 'succeeded');
    const { body } = await h.api('GET', `/v1/endpoints/${ep.id}`);
    expect(body.circuit.state).toBe('closed');
    expect(body.circuit.windowFailures).toBeGreaterThan(0);
  });

  it('limits delivery rate per endpoint', async () => {
    await endpoint('/rate', { event_types: ['rate.test'], rate_limit_per_sec: 10 });
    const ids: string[] = [];
    for (let i = 0; i < 30; i++) ids.push((await event('rate.test', { i })).deliveries[0]!.id);
    for (const id of ids) await waitForStatus(h, id, 'succeeded');
    const at = h.receiver.at('/rate').map((r) => r.at).sort((a, b) => a - b);
    // Bucket of 10 then 10/s: 30 deliveries need >= ~2s.
    expect(at.at(-1)! - at[0]!).toBeGreaterThanOrEqual(1800);
    // No 1-second window contains more than burst (10) + rate (10).
    for (let i = 0; i < at.length; i++) expect(at.filter((t) => t >= at[i]! && t < at[i]! + 1000).length).toBeLessThanOrEqual(20);
  });
});

describe('reconciler (at-least-once safety net)', () => {
  it('delivers a committed delivery whose queue job was lost', async () => {
    const ep = await endpoint('/orphan', { event_types: ['orphan.test'] });
    // Simulate a crash between the Postgres commit and the Redis enqueue: write the rows, skip the queue.
    const { rows: ev } = await h.ctx.db.query(`INSERT INTO events (type, payload) VALUES ('orphan.test', '{}') RETURNING id`);
    const { rows: d } = await h.ctx.db.query(
      `INSERT INTO deliveries (event_id, endpoint_id, next_attempt_at) VALUES ($1, $2, now() - interval '1 minute') RETURNING id`,
      [ev[0].id, ep.id],
    );
    const id = d[0].id as string;
    expect(await h.ctx.queue.getJob(jobId(id, 0))).toBeUndefined();
    await waitForStatus(h, id, 'succeeded', 5000);
    expect(h.receiver.at('/orphan')).toHaveLength(1);
  });

  it('is idempotent: re-enqueueing an already-queued delivery does not duplicate it', async () => {
    h.receiver.on('/dupe', (_r, res) => setTimeout(() => res.writeHead(200).end(), 50));
    await endpoint('/dupe', { event_types: ['dupe.test'] });
    const ev = await event('dupe.test');
    const id = ev.deliveries[0]!.id;
    await h.ctx.db.query(`UPDATE deliveries SET next_attempt_at = now() - interval '1 minute' WHERE id = $1`, [id]);
    await Promise.all([reconcileOnce(h.ctx, h.metrics), reconcileOnce(h.ctx, h.metrics)]);
    await waitForStatus(h, id, 'succeeded');
    await new Promise((r) => setTimeout(r, 300));
    expect(h.receiver.at('/dupe')).toHaveLength(1);
  });
});

describe('metrics', () => {
  it('exposes Prometheus metrics', async () => {
    const res = await h.app.inject({ method: 'GET', url: '/metrics' });
    expect(res.statusCode).toBe(200);
    expect(res.body).toContain('hookrelay_delivery_attempts_total');
    expect(res.body).toContain('hookrelay_deliveries_dead_lettered_total');
  });
});
