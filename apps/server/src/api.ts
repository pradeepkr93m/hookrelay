import { timingSafeEqual } from 'node:crypto';
import { existsSync } from 'node:fs';
import fastifyStatic from '@fastify/static';
import Fastify, { type FastifyBaseLogger, type FastifyInstance } from 'fastify';
import { z } from 'zod';
import type { Context } from './context.js';
import type { Metrics } from './metrics.js';
import { enqueue } from './queue.js';
import * as repo from './repo.js';
import { scheduleBounds } from './retry.js';

const uuid = z.string().uuid();
const eventType = z.string().min(1).max(200).regex(/^[A-Za-z0-9_.-]+$/, 'letters, digits, _ . - only');
const subscription = z.string().regex(/^(\*|[A-Za-z0-9_.-]+(\.\*)?)$/, "an event type, a prefix like 'payment.*', or '*'");
const httpUrl = z
  .string()
  .url()
  .refine((u) => /^https?:\/\//.test(u), 'must be http(s)');

export async function buildApi(ctx: Context, metrics: Metrics): Promise<FastifyInstance> {
  const { cfg, db, queue, guards } = ctx;
  const app = Fastify({ loggerInstance: ctx.log as unknown as FastifyBaseLogger, bodyLimit: 512 * 1024 });

  app.setErrorHandler((err, req, reply) => {
    if (err instanceof z.ZodError) return reply.code(400).send({ error: 'validation_error', issues: err.issues });
    const e = err as Error & { statusCode?: number };
    const status = e.statusCode ?? 500;
    if (status >= 500) req.log.error({ err }, 'request failed');
    return reply.code(status).send({ error: status >= 500 ? 'internal_error' : e.message });
  });

  // ---- auth for the management API ----
  const key = Buffer.from(cfg.API_KEY);
  app.addHook('onRequest', async (req, reply) => {
    if (!req.url.startsWith('/v1/') || key.length === 0) return;
    const given = Buffer.from((req.headers.authorization ?? '').replace(/^Bearer\s+/i, ''));
    if (given.length !== key.length || !timingSafeEqual(given, key)) return reply.code(401).send({ error: 'unauthorized' });
  });

  // ---- health & metrics ----
  app.get('/healthz', async () => ({ ok: true }));
  app.get('/readyz', async (_req, reply) => {
    try {
      await db.query('SELECT 1');
      await ctx.redis.ping();
      return { ok: true };
    } catch (err) {
      return reply.code(503).send({ ok: false, error: (err as Error).message });
    }
  });
  app.get('/metrics', async (_req, reply) => {
    reply.header('content-type', metrics.registry.contentType);
    return metrics.registry.metrics();
  });

  // ---- endpoints ----
  const endpointCreate = z.object({
    url: httpUrl,
    description: z.string().max(500).default(''),
    event_types: z.array(subscription).min(1).max(100).default(['*']),
    max_attempts: z.number().int().min(1).max(50).default(cfg.DEFAULT_MAX_ATTEMPTS),
    rate_limit_per_sec: z.number().int().min(1).max(10_000).default(cfg.DEFAULT_RATE_LIMIT_PER_SEC),
  });
  const endpointPatch = endpointCreate.partial().extend({ enabled: z.boolean().optional() }).strict();

  app.post('/v1/endpoints', async (req, reply) => {
    const body = endpointCreate.parse(req.body);
    const ep = await repo.createEndpoint(db, body);
    return reply.code(201).send(ep); // the only response that includes the secret besides GET /:id
  });

  app.get('/v1/endpoints', async () => {
    const rows = await repo.listEndpointsWithStats(db);
    const breakers = await guards.breakerSnapshot(rows.map((r) => r.id));
    return { data: rows.map((r) => ({ ...r, circuit: breakers[r.id] })) };
  });

  app.get('/v1/endpoints/:id', async (req, reply) => {
    const id = uuid.parse((req.params as { id: string }).id);
    const ep = await repo.getEndpoint(db, id);
    if (!ep) return reply.code(404).send({ error: 'not_found' });
    const circuit = (await guards.breakerSnapshot([id]))[id];
    return { ...ep, circuit, retry_schedule: scheduleBounds(ep.max_attempts, { baseMs: cfg.RETRY_BASE_MS, maxMs: cfg.RETRY_MAX_MS }) };
  });

  app.patch('/v1/endpoints/:id', async (req, reply) => {
    const id = uuid.parse((req.params as { id: string }).id);
    const ep = await repo.updateEndpoint(db, id, endpointPatch.parse(req.body));
    return ep ?? reply.code(404).send({ error: 'not_found' });
  });

  app.post('/v1/endpoints/:id/rotate-secret', async (req, reply) => {
    const id = uuid.parse((req.params as { id: string }).id);
    const ep = await repo.updateEndpoint(db, id, { secret: repo.newSecret() });
    return ep ?? reply.code(404).send({ error: 'not_found' });
  });

  app.delete('/v1/endpoints/:id', async (req, reply) => {
    const id = uuid.parse((req.params as { id: string }).id);
    return (await repo.deleteEndpoint(db, id)) ? reply.code(204).send() : reply.code(404).send({ error: 'not_found' });
  });

  // ---- events ----
  const eventCreate = z.object({
    type: eventType,
    payload: z.unknown().refine((v) => v !== undefined, 'payload is required'),
    idempotency_key: z.string().min(1).max(200).optional(),
  });

  app.post('/v1/events', async (req, reply) => {
    const body = eventCreate.parse(req.body);
    const headerKey = req.headers['idempotency-key'];
    const idempotency_key = body.idempotency_key ?? (typeof headerKey === 'string' ? headerKey : undefined);
    const res = await repo.ingestEvent(db, { type: body.type, payload: body.payload, idempotency_key });
    metrics.eventsIngested.inc({ duplicate: String(res.duplicate) });
    if (!res.duplicate) {
      metrics.deliveriesCreated.inc(res.deliveries.length);
      // If this fails or the process dies here, the rows are already committed and the reconciler enqueues them.
      await enqueue(queue, res.deliveries).catch((err) => req.log.error({ err }, 'enqueue failed; reconciler will pick up'));
    }
    return reply.code(res.duplicate ? 200 : 202).send({
      id: res.event.id,
      type: res.event.type,
      duplicate: res.duplicate,
      deliveries: res.deliveries.map((d) => ({ id: d.id, endpoint_id: d.endpoint_id })),
    });
  });

  // ---- deliveries ----
  const deliveryQuery = z.object({
    status: z.enum(['pending', 'delivering', 'succeeded', 'dead']).optional(),
    endpoint_id: uuid.optional(),
    event_type: eventType.optional(),
    before: z.coerce.date().optional(),
    limit: z.coerce.number().int().min(1).max(500).default(50),
  });

  app.get('/v1/deliveries', async (req) => {
    const rows = await repo.listDeliveries(db, deliveryQuery.parse(req.query));
    const last = rows.at(-1) as { created_at: Date } | undefined;
    return { data: rows, next_before: rows.length > 0 && last ? last.created_at : null };
  });

  app.get('/v1/deliveries/:id', async (req, reply) => {
    const id = uuid.parse((req.params as { id: string }).id);
    const d = await repo.getDeliveryDetail(db, id);
    return d ?? reply.code(404).send({ error: 'not_found' });
  });

  app.post('/v1/deliveries/:id/replay', async (req, reply) => {
    const id = uuid.parse((req.params as { id: string }).id);
    const row = await repo.replayOne(db, id);
    if (!row) {
      const exists = await repo.getDeliveryDetail(db, id);
      return exists
        ? reply.code(409).send({ error: 'delivery is still in progress; only succeeded or dead deliveries can be replayed' })
        : reply.code(404).send({ error: 'not_found' });
    }
    await enqueue(queue, [row]);
    metrics.replays.inc({ mode: 'single' });
    return reply.code(202).send({ id: row.id, replay_count: row.replay_count });
  });

  const bulkReplay = z.object({
    ids: z.array(uuid).max(10_000).optional(),
    status: z.enum(['dead', 'succeeded']).default('dead'),
    endpoint_id: uuid.optional(),
    since: z.coerce.date().optional(),
    limit: z.number().int().min(1).max(10_000).default(1000),
  });

  app.post('/v1/deliveries/replay', async (req, reply) => {
    const f = bulkReplay.parse(req.body ?? {});
    const rows = await repo.replayBulk(db, f);
    for (let i = 0; i < rows.length; i += 500) await enqueue(queue, rows.slice(i, i + 500));
    metrics.replays.inc({ mode: 'bulk' }, rows.length);
    return reply.code(202).send({ replayed: rows.length, ids: rows.map((r) => r.id) });
  });

  app.get('/v1/stats', async () => {
    const [deliveries, queueCounts] = await Promise.all([
      repo.statusCounts(db),
      queue.getJobCounts('waiting', 'active', 'delayed', 'failed', 'prioritized'),
    ]);
    return { deliveries, queue: queueCounts };
  });

  // ---- dashboard ----
  if (cfg.DASHBOARD_DIR && existsSync(cfg.DASHBOARD_DIR)) {
    await app.register(fastifyStatic, { root: cfg.DASHBOARD_DIR, prefix: '/' });
  }

  return app;
}
