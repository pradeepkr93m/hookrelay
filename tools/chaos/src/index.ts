/**
 * Chaos / load test for HookRelay.
 *
 *  1. Starts a deliberately unreliable webhook receiver (5 endpoints with different failure profiles:
 *     5xx, 429 + Retry-After, timeouts after processing, connection resets, a 25 s full outage).
 *  2. Registers those endpoints and fires N events at a target rate.
 *  3. Optionally SIGKILLs worker processes on an interval and wipes Redis mid-run.
 *  4. Waits for every delivery to settle, replays the DLQ once, then audits:
 *     every expected (event, endpoint) pair must have been processed by the receiver with a
 *     valid signature. Anything missing is LOST — the number this test exists to keep at zero.
 */
import { type ChildProcess, spawn } from 'node:child_process';
import { mkdirSync, writeFileSync } from 'node:fs';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { parseArgs } from 'node:util';
import { DELIVERY_ID_HEADER, SIGNATURE_HEADER, isValid } from '@hookrelay/verify';
import { Redis } from 'ioredis';

const { values: opt } = parseArgs({
  options: {
    api: { type: 'string', default: 'http://localhost:3000' },
    key: { type: 'string', default: process.env.API_KEY ?? 'dev-api-key' },
    events: { type: 'string', default: '2000' },
    rps: { type: 'string', default: '200' },
    'receiver-port': { type: 'string', default: '4000' },
    // How the WORKER reaches this receiver (host.docker.internal when the worker runs in Docker).
    'receiver-host': { type: 'string', default: '127.0.0.1' },
    'timeout-ms': { type: 'string', default: '1500' }, // must match the server's DELIVERY_TIMEOUT_MS
    'max-attempts': { type: 'string', default: '15' },
    // Spawn and kill workers locally: e.g. --worker-cmd "node apps/server/dist/worker-main.js"
    'worker-cmd': { type: 'string' },
    workers: { type: 'string', default: '2' },
    'kill-every': { type: 'string', default: '0' }, // seconds; 0 = never
    // Wipe the Redis queue N seconds into the run (simulates Redis data loss / failover).
    'flush-redis-at': { type: 'string', default: '0' },
    redis: { type: 'string', default: process.env.REDIS_URL ?? 'redis://localhost:6379' },
    'settle-timeout': { type: 'string', default: '600' },
    out: { type: 'string', default: 'results' },
  },
});

const N_EVENTS = Number(opt.events);
const RPS = Number(opt.rps);
const TIMEOUT_MS = Number(opt['timeout-ms']);
const runId = Date.now().toString(36);
const t0 = Date.now();
const elapsed = () => ((Date.now() - t0) / 1000).toFixed(1).padStart(6);
const log = (...a: unknown[]) => console.log(`[${elapsed()}s]`, ...a);

// ---------------------------------------------------------------- receiver

type Profile = { name: string; describe: string; handle: (res: ServerResponse, process: () => void) => void };
const rnd = Math.random;
const later = (ms: number, fn: () => void) => setTimeout(fn, ms);
let outageUntil = 0;
let allHealthy = false;

const profiles: Profile[] = [
  {
    name: 'mostly-ok',
    describe: '10% HTTP 500',
    handle: (res, process) => (rnd() < 0.1 ? res.writeHead(500).end() : (process(), res.writeHead(200).end())),
  },
  {
    name: 'flaky',
    describe: '20% 500, 5% 429 Retry-After: 1, 5% reset, 5% processed-then-timeout',
    handle: (res, process) => {
      const r = rnd();
      if (r < 0.2) res.writeHead(500).end();
      else if (r < 0.25) res.writeHead(429, { 'retry-after': '1' }).end();
      else if (r < 0.3) res.socket?.destroy();
      else if (r < 0.35) (process(), later(TIMEOUT_MS + 500, () => res.writeHead(200).end())); // ack lost → duplicate
      else (process(), res.writeHead(200).end());
    },
  },
  {
    name: 'very-flaky',
    describe: '50% failures (500/502/reset)',
    handle: (res, process) => {
      const r = rnd();
      if (r < 0.3) res.writeHead(500).end();
      else if (r < 0.4) res.writeHead(502).end();
      else if (r < 0.5) res.socket?.destroy();
      else (process(), res.writeHead(204).end());
    },
  },
  {
    name: 'outage',
    describe: '100% 503 for the first 25 s, then healthy',
    handle: (res, process) => (Date.now() < outageUntil ? res.writeHead(503).end('down for maintenance') : (process(), res.writeHead(200).end())),
  },
  {
    name: 'slow',
    describe: '50–400 ms latency, 3% processed-then-timeout',
    handle: (res, process) => {
      if (rnd() < 0.03) return void (process(), later(TIMEOUT_MS + 500, () => res.writeHead(200).end()));
      later(50 + rnd() * 350, () => (process(), res.writeHead(200).end()));
    },
  },
];

interface DeliveryRecord {
  processed: number; // times the receiver ran its side effect
  firstProcessedAt?: number;
  requests: number;
}
const byDelivery = new Map<string, DeliveryRecord>();
const secrets = new Map<string, string>(); // path -> secret
let badSignatures = 0;
let totalRequests = 0;

function onRequest(req: IncomingMessage, res: ServerResponse) {
  const chunks: Buffer[] = [];
  req.on('data', (c: Buffer) => chunks.push(c));
  req.on('end', () => {
    totalRequests++;
    const path = req.url ?? '';
    const idx = Number(path.split('/').pop());
    const profile = profiles[idx];
    const secret = secrets.get(path);
    const body = Buffer.concat(chunks);
    if (!profile || !secret) return void res.writeHead(404).end();
    if (!isValid(body, req.headers[SIGNATURE_HEADER], secret)) {
      badSignatures++;
      return void res.writeHead(400).end('bad signature');
    }
    const id = String(req.headers[DELIVERY_ID_HEADER]);
    const rec = byDelivery.get(id) ?? { processed: 0, requests: 0 };
    byDelivery.set(id, rec);
    rec.requests++;
    const process = () => {
      rec.processed++;
      rec.firstProcessedAt ??= Date.now();
    };
    if (allHealthy) return void (process(), res.writeHead(200).end());
    profile.handle(res, process);
  });
}

// ---------------------------------------------------------------- api helpers

async function api<T>(method: string, path: string, body?: unknown): Promise<T> {
  const res = await fetch(`${opt.api}${path}`, {
    method,
    headers: { authorization: `Bearer ${opt.key}`, ...(body ? { 'content-type': 'application/json' } : {}) },
    body: body ? JSON.stringify(body) : undefined,
  });
  if (!res.ok) throw new Error(`${method} ${path} -> ${res.status} ${await res.text()}`);
  return (await res.json()) as T;
}

// ---------------------------------------------------------------- worker chaos

const workers: ChildProcess[] = [];
let kills = 0;
function spawnWorker() {
  const [cmd, ...args] = opt['worker-cmd']!.split(' ');
  const child = spawn(cmd!, args, { stdio: ['ignore', 'ignore', 'inherit'], env: process.env });
  workers.push(child);
  child.on('exit', () => workers.splice(workers.indexOf(child), 1));
}

function pct(sorted: number[], p: number) {
  if (sorted.length === 0) return 0;
  return sorted[Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length))]!;
}

// ---------------------------------------------------------------- main

async function main() {
  const server = createServer(onRequest);
  server.keepAliveTimeout = 30_000;
  await new Promise<void>((r) => server.listen(Number(opt['receiver-port']), '0.0.0.0', r));
  log(`receiver listening on :${opt['receiver-port']}`);

  if (opt['worker-cmd']) {
    for (let i = 0; i < Number(opt.workers); i++) spawnWorker();
    log(`spawned ${opt.workers} workers: ${opt['worker-cmd']}`);
  }

  const endpoints: Array<{ id: string; profile: Profile }> = [];
  for (const [i, profile] of profiles.entries()) {
    const path = `/${runId}/${i}`;
    const ep = await api<{ id: string; secret: string }>('POST', '/v1/endpoints', {
      url: `http://${opt['receiver-host']}:${opt['receiver-port']}${path}`,
      description: `chaos ${runId}: ${profile.name} (${profile.describe})`,
      event_types: [`chaos.${runId}.*`],
      max_attempts: Number(opt['max-attempts']),
      rate_limit_per_sec: 500,
    });
    secrets.set(path, ep.secret);
    endpoints.push({ id: ep.id, profile });
  }
  log(`registered ${endpoints.length} endpoints (${profiles.map((p) => p.name).join(', ')})`);

  // Chaos timers
  outageUntil = Date.now() + 25_000;
  const timers: NodeJS.Timeout[] = [];
  const killEvery = Number(opt['kill-every']);
  if (opt['worker-cmd'] && killEvery > 0) {
    timers.push(
      setInterval(() => {
        const victim = workers[Math.floor(rnd() * workers.length)];
        if (!victim) return;
        victim.kill('SIGKILL');
        kills++;
        log(`SIGKILL worker pid ${victim.pid} (kill #${kills}); respawning`);
        setTimeout(spawnWorker, 1000);
      }, killEvery * 1000),
    );
  }
  let flushed = false;
  const flushAt = Number(opt['flush-redis-at']);
  if (flushAt > 0) {
    timers.push(
      setTimeout(async () => {
        const redis = new Redis(opt.redis!);
        const counts = await api<{ queue: Record<string, number> }>('GET', '/v1/stats');
        await redis.flushdb();
        redis.disconnect();
        flushed = true;
        log(`FLUSHDB on Redis: wiped queue (${JSON.stringify(counts.queue)}), breaker and rate-limit state`);
      }, flushAt * 1000),
    );
  }

  // Load
  const expected = new Map<string, number>(); // deliveryId -> event posted at
  const ingestStart = Date.now();
  let sent = 0;
  let ingestErrors = 0;
  const interval = 1000 / RPS;
  await new Promise<void>((resolve) => {
    let inFlight = 0;
    const tick = () => {
      const due = Math.min(N_EVENTS, Math.floor((Date.now() - ingestStart) / interval) + 1);
      while (sent < due) {
        const n = sent++;
        inFlight++;
        const postedAt = Date.now();
        api<{ deliveries: Array<{ id: string }> }>('POST', '/v1/events', { type: `chaos.${runId}.order`, payload: { n, runId }, idempotency_key: `${runId}-${n}` })
          .then((r) => r.deliveries.forEach((d) => expected.set(d.id, postedAt)))
          .catch((err) => {
            ingestErrors++;
            log('ingest error', (err as Error).message);
          })
          .finally(() => {
            inFlight--;
            if (sent >= N_EVENTS && inFlight === 0) resolve();
          });
      }
      if (sent < N_EVENTS) setTimeout(tick, 5);
    };
    tick();
  });
  const ingestSecs = (Date.now() - ingestStart) / 1000;
  log(`ingested ${N_EVENTS} events → ${expected.size} deliveries in ${ingestSecs.toFixed(1)}s (${(N_EVENTS / ingestSecs).toFixed(0)} events/s), ${ingestErrors} errors`);

  // Settle
  const settle = async (label: string) => {
    const deadline = Date.now() + Number(opt['settle-timeout']) * 1000;
    let last = '';
    for (;;) {
      const eps = await api<{ data: Array<{ id: string; pending: number; succeeded: number; dead: number }> }>('GET', '/v1/endpoints');
      const mine = eps.data.filter((e) => endpoints.some((x) => x.id === e.id));
      const agg = mine.reduce((a, e) => ({ pending: a.pending + e.pending, succeeded: a.succeeded + e.succeeded, dead: a.dead + e.dead }), { pending: 0, succeeded: 0, dead: 0 });
      const line = `${label}: pending ${agg.pending}, succeeded ${agg.succeeded}, dead ${agg.dead}`;
      if (line !== last) log(line);
      last = line;
      if (agg.pending === 0 && agg.succeeded + agg.dead >= expected.size) return { agg, perEndpoint: mine };
      if (Date.now() > deadline) return { agg, perEndpoint: mine, timedOut: true };
      await new Promise((r) => setTimeout(r, 1000));
    }
  };

  const first = await settle('settling');
  timers.forEach((t) => clearInterval(t));
  const settledAt = Date.now();

  // Replay the DLQ against a now-healthy receiver.
  let replayed = 0;
  if (first.agg.dead > 0) {
    allHealthy = true;
    for (const ep of endpoints) {
      const r = await api<{ replayed: number }>('POST', '/v1/deliveries/replay', { status: 'dead', endpoint_id: ep.id, limit: 10_000 });
      replayed += r.replayed;
    }
    log(`receiver made healthy; bulk-replayed ${replayed} dead-lettered deliveries`);
  }
  const final = first.agg.dead > 0 ? await settle('after replay') : first;

  // Audit
  const lost = [...expected.keys()].filter((id) => !(byDelivery.get(id)?.processed));
  const unknown = [...byDelivery.keys()].filter((id) => !expected.has(id));
  const dupes = [...expected.keys()].reduce((s, id) => s + Math.max(0, (byDelivery.get(id)?.processed ?? 0) - 1), 0);
  const latencies = [...expected.entries()]
    .map(([id, postedAt]) => (byDelivery.get(id)?.firstProcessedAt ?? NaN) - postedAt)
    .filter((x) => Number.isFinite(x))
    .sort((a, b) => a - b);
  const reqs = [...expected.keys()].map((id) => byDelivery.get(id)?.requests ?? 0);

  const result = {
    runId,
    config: { events: N_EVENTS, rps: RPS, endpoints: profiles.map((p) => `${p.name}: ${p.describe}`), maxAttempts: Number(opt['max-attempts']), workers: opt['worker-cmd'] ? Number(opt.workers) : 'external', killEverySec: killEvery, flushRedisAtSec: flushAt },
    ingest: { seconds: +ingestSecs.toFixed(2), eventsPerSec: Math.round(N_EVENTS / ingestSecs), errors: ingestErrors },
    deliveriesExpected: expected.size,
    firstPass: { succeeded: first.agg.succeeded, deadLettered: first.agg.dead, timedOut: Boolean(first.timedOut), settleSeconds: +((settledAt - t0) / 1000).toFixed(1) },
    dlqReplayed: replayed,
    final: { succeeded: final.agg.succeeded, dead: final.agg.dead, pending: final.agg.pending },
    receiver: {
      httpRequests: totalRequests,
      requestsPerDelivery: +(reqs.reduce((a, b) => a + b, 0) / Math.max(1, reqs.length)).toFixed(2),
      badSignatures,
      duplicateProcessing: dupes,
      duplicateRatePct: +((dupes / Math.max(1, expected.size)) * 100).toFixed(2),
    },
    chaos: { workerKills: kills, redisFlushed: flushed },
    lost: lost.length,
    unknownDeliveries: unknown.length,
    endToEndMs: { p50: pct(latencies, 50), p95: pct(latencies, 95), p99: pct(latencies, 99), max: latencies.at(-1) ?? 0 },
  };

  mkdirSync(opt.out!, { recursive: true });
  const file = `${opt.out}/chaos-${runId}.json`;
  writeFileSync(file, JSON.stringify(result, null, 2));
  console.log('\n' + JSON.stringify(result, null, 2));
  console.log(`\n${result.lost === 0 ? 'PASS' : 'FAIL'}: ${result.lost} of ${expected.size} deliveries lost. Results written to ${file}`);

  for (const w of [...workers]) w.kill('SIGTERM');
  server.closeAllConnections();
  server.close();
  process.exit(result.lost === 0 && !final.timedOut ? 0 : 1);
}

main().catch((err) => {
  console.error(err);
  for (const w of workers) w.kill('SIGKILL');
  process.exit(2);
});
