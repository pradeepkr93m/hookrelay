import { createServer, type IncomingHttpHeaders, type Server, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import type { FastifyInstance } from 'fastify';
import pg from 'pg';
import { buildApi } from '../src/api.js';
import { loadConfig, type Config } from '../src/config.js';
import { createContext, type Context } from '../src/context.js';
import { createMetrics, type Metrics } from '../src/metrics.js';
import { startWorker } from '../src/worker.js';

export const TEST_DATABASE_URL = process.env.TEST_DATABASE_URL ?? 'postgres://hookrelay:hookrelay@localhost:5432/hookrelay_test';
export const TEST_REDIS_URL = process.env.TEST_REDIS_URL ?? 'redis://localhost:6379/15';
export const API_KEY = 'test-key';

export interface ReceivedRequest {
  path: string;
  headers: IncomingHttpHeaders;
  body: string;
  at: number;
}

/** A programmable webhook receiver. */
export class Receiver {
  requests: ReceivedRequest[] = [];
  handlers = new Map<string, (req: ReceivedRequest, res: ServerResponse, nth: number) => void>();
  private server!: Server;
  base = '';

  async start() {
    this.server = createServer((req, res) => {
      const chunks: Buffer[] = [];
      req.on('data', (c: Buffer) => chunks.push(c));
      req.on('end', () => {
        const r: ReceivedRequest = { path: req.url ?? '/', headers: req.headers, body: Buffer.concat(chunks).toString('utf8'), at: Date.now() };
        this.requests.push(r);
        const nth = this.requests.filter((x) => x.path === r.path).length;
        const h = this.handlers.get(r.path);
        if (h) h(r, res, nth);
        else res.writeHead(200).end('ok');
      });
    });
    await new Promise<void>((resolve) => this.server.listen(0, '127.0.0.1', resolve));
    this.base = `http://127.0.0.1:${(this.server.address() as AddressInfo).port}`;
  }

  on(path: string, h: (req: ReceivedRequest, res: ServerResponse, nth: number) => void) {
    this.handlers.set(path, h);
    return `${this.base}${path}`;
  }

  at(path: string) {
    return this.requests.filter((r) => r.path === path);
  }

  async stop() {
    this.server.closeAllConnections();
    await new Promise<void>((resolve) => this.server.close(() => resolve()));
  }
}

export interface Harness {
  cfg: Config;
  ctx: Context;
  metrics: Metrics;
  app: FastifyInstance;
  worker: ReturnType<typeof startWorker>;
  receiver: Receiver;
  api<T = any>(method: 'GET' | 'POST' | 'PATCH' | 'DELETE', url: string, body?: unknown): Promise<{ status: number; body: T }>;
  close(): Promise<void>;
}

export async function resetDatabase() {
  const c = new pg.Client({ connectionString: TEST_DATABASE_URL });
  await c.connect();
  await c.query('DROP SCHEMA public CASCADE; CREATE SCHEMA public;');
  await c.end();
}

export async function startHarness(overrides: Partial<Record<keyof Config, string>> = {}): Promise<Harness> {
  const cfg = loadConfig({
    DATABASE_URL: TEST_DATABASE_URL,
    REDIS_URL: TEST_REDIS_URL,
    API_KEY,
    LOG_LEVEL: 'error',
    RETRY_BASE_MS: '40',
    RETRY_MAX_MS: '400',
    DELIVERY_TIMEOUT_MS: '1000',
    BREAKER_MIN_REQUESTS: '3',
    BREAKER_COOLDOWN_MS: '600',
    RECONCILE_INTERVAL_MS: '200',
    RECONCILE_GRACE_MS: '300',
    WORKER_CONCURRENCY: '10',
    ...overrides,
  });
  const ctx = await createContext(cfg, { name: 'test', migrate: true });
  await ctx.redis.flushdb();
  const metrics = createMetrics('worker');
  const app = await buildApi(ctx, metrics);
  const worker = startWorker(ctx, metrics);
  const receiver = new Receiver();
  await receiver.start();
  return {
    cfg,
    ctx,
    metrics,
    app,
    worker,
    receiver,
    async api(method, url, body) {
      const res = await app.inject({ method, url, payload: body as object | undefined, headers: { authorization: `Bearer ${API_KEY}` } });
      return { status: res.statusCode, body: (res.body ? res.json() : undefined) as never };
    },
    async close() {
      await worker.close();
      await app.close();
      await receiver.stop();
      await ctx.close();
    },
  };
}

export async function waitFor<T>(fn: () => Promise<T | undefined | false>, timeoutMs = 15_000, label = 'condition'): Promise<T> {
  const until = Date.now() + timeoutMs;
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() > until) throw new Error(`timed out waiting for ${label}`);
    await new Promise((r) => setTimeout(r, 25));
  }
}

export async function deliveryStatus(h: Harness, id: string) {
  const { rows } = await h.ctx.db.query('SELECT status, attempt_count, total_attempts, replay_count FROM deliveries WHERE id = $1', [id]);
  return rows[0] as { status: string; attempt_count: number; total_attempts: number; replay_count: number };
}

export async function waitForStatus(h: Harness, id: string, status: string, timeoutMs?: number) {
  return waitFor(async () => {
    const d = await deliveryStatus(h, id);
    return d?.status === status ? d : undefined;
  }, timeoutMs, `delivery ${id} -> ${status}`);
}
