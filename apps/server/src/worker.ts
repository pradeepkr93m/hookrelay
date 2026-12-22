import { DelayedError, type Job, Worker } from 'bullmq';
import type { Context } from './context.js';
import type { Metrics } from './metrics.js';
import { enqueue, QUEUE_NAME, type DeliveryJob } from './queue.js';
import * as repo from './repo.js';
import { nextDelayMs, retryAfterMs } from './retry.js';
import { send } from './sender.js';

export type ProcessResult = 'succeeded' | 'retry' | 'dead' | 'deferred' | 'noop';

/** Small random spread so that deferred deliveries for one endpoint do not wake in lockstep. */
const spread = (ms: number) => Math.round(ms + Math.random() * Math.min(250, ms * 0.2 + 20));

/**
 * Process one delivery job. Every decision is made from the Postgres row, so a job that is
 * duplicated, delayed or re-created by the reconciler is harmless.
 */
export async function processDelivery(ctx: Context, metrics: Metrics, job: Job<DeliveryJob>, token?: string): Promise<ProcessResult> {
  const { cfg, db, guards } = ctx;
  const deferTo = async (ms: number, reason: string): Promise<never> => {
    metrics.deferred.inc({ reason });
    await repo.postpone(db, job.data.deliveryId, ms, reason);
    await job.moveToDelayed(Date.now() + ms, token);
    throw new DelayedError();
  };

  const work = await repo.loadWork(db, job.data.deliveryId);
  if (!work) return 'noop';
  const { delivery, endpoint, event } = work;
  if (delivery.status === 'succeeded' || delivery.status === 'dead') return 'noop';
  if (delivery.status === 'delivering' && delivery.lease_until && delivery.lease_until.getTime() > Date.now()) {
    // Another worker holds the lease (or held it and crashed). Check back when it expires.
    return deferTo(delivery.lease_until.getTime() - Date.now() + 100, 'leased');
  }

  const early = delivery.next_attempt_at.getTime() - Date.now();
  if (delivery.status === 'pending' && early > 1000) return deferTo(early, 'not_due');

  if (!endpoint.enabled) return deferTo(spread(60_000), 'endpoint_disabled');

  // AbortSignal.timeout bounds the whole attempt (headers and body), so this lease cannot expire under a live worker.
  const leaseMs = cfg.DELIVERY_TIMEOUT_MS + 5_000;
  const gate = await guards.breakerAllow(endpoint.id, cfg.DELIVERY_TIMEOUT_MS + 5_000);
  if (!gate.allowed) return deferTo(spread(Math.max(gate.waitMs, 100)), 'circuit_open');

  const wait = await guards.takeToken(endpoint.id, endpoint.rate_limit_per_sec);
  if (wait > 0) return deferTo(spread(wait), 'rate_limited');

  const claimed = await repo.claim(db, delivery.id, leaseMs);
  if (!claimed) return 'noop';

  const res = await send(endpoint, claimed, event, cfg.DELIVERY_TIMEOUT_MS);
  metrics.attempts.inc({ outcome: res.outcome });
  metrics.attemptDuration.observe({ outcome: res.outcome }, res.durationMs / 1000);

  const success = res.outcome === 'success';
  const breakerState = await guards.breakerRecord(endpoint.id, success, {
    minRequests: cfg.BREAKER_MIN_REQUESTS,
    failureRate: cfg.BREAKER_FAILURE_RATE,
    windowMs: cfg.BREAKER_WINDOW_MS,
    cooldownMs: cfg.BREAKER_COOLDOWN_MS,
  });
  if (!success && breakerState === 'open' && gate.state === 'closed') metrics.breakerTransitions.inc();

  const failedSoFar = claimed.attempt_count + 1;
  let next: repo.AttemptRecord['next'];
  if (success) next = { status: 'succeeded' };
  else if (failedSoFar >= endpoint.max_attempts) next = { status: 'dead' };
  else {
    const ra = res.statusCode === 429 || res.statusCode === 503 ? retryAfterMs(res.retryAfter) : undefined;
    next = { status: 'pending', retryInMs: nextDelayMs(failedSoFar, { baseMs: cfg.RETRY_BASE_MS, maxMs: cfg.RETRY_MAX_MS }, ra) };
  }

  await repo.recordAttempt(db, claimed, {
    startedAt: res.startedAt,
    durationMs: res.durationMs,
    outcome: res.outcome,
    statusCode: res.statusCode,
    error: res.error,
    responseSnippet: res.responseSnippet,
    next,
  });

  if (next.status === 'succeeded') {
    metrics.endToEnd.observe((Date.now() - new Date(event.created_at).getTime()) / 1000);
    return 'succeeded';
  }
  if (next.status === 'dead') {
    metrics.deadLettered.inc();
    ctx.log.warn({ deliveryId: delivery.id, endpointId: endpoint.id, attempts: failedSoFar }, 'delivery dead-lettered');
    return 'dead';
  }
  // Same job, moved back to the delayed set: the job id stays stable for the whole round.
  await job.moveToDelayed(Date.now() + next.retryInMs, token);
  throw new DelayedError();
}

/**
 * Safety net for at-least-once delivery. Postgres is the source of truth; the Redis queue is only a
 * schedule. If a job is lost (crash between commit and enqueue, Redis flush or failover, a job that
 * failed unexpectedly) the delivery row stays 'pending' and overdue, or 'delivering' with an
 * expired lease, and is re-enqueued here. Deterministic job ids make this idempotent.
 */
export async function reconcileOnce(ctx: Context, metrics: Metrics, limit = 1000): Promise<number> {
  const orphans = await repo.findOrphans(ctx.db, ctx.cfg.RECONCILE_GRACE_MS, limit);
  if (orphans.length === 0) return 0;
  await enqueue(ctx.queue, orphans);
  metrics.reconciled.inc(orphans.length);
  ctx.log.info({ count: orphans.length }, 'reconciler re-enqueued deliveries');
  return orphans.length;
}

export function startWorker(ctx: Context, metrics: Metrics, opts: { queuePrefix?: string; reconcile?: boolean } = {}) {
  const worker = new Worker<DeliveryJob, ProcessResult>(QUEUE_NAME, (job, token) => processDelivery(ctx, metrics, job, token), {
    connection: ctx.redis,
    prefix: opts.queuePrefix ?? 'hookrelay',
    concurrency: ctx.cfg.WORKER_CONCURRENCY,
    // A crashed worker's active jobs are picked up again after the lock expires.
    lockDuration: ctx.cfg.DELIVERY_TIMEOUT_MS + 5_000,
    maxStalledCount: 3,
  });
  worker.on('failed', (job, err) => ctx.log.error({ err, jobId: job?.id }, 'delivery job failed unexpectedly; the reconciler will retry it'));
  worker.on('error', (err) => ctx.log.error({ err }, 'worker error'));

  let timer: NodeJS.Timeout | undefined;
  if (opts.reconcile !== false) {
    const tick = async () => {
      // One reconciler at a time across all workers.
      const lock = await ctx.redis.set('hookrelay:reconciler-lock', String(process.pid), 'PX', ctx.cfg.RECONCILE_INTERVAL_MS, 'NX');
      if (lock) await reconcileOnce(ctx, metrics).catch((err) => ctx.log.error({ err }, 'reconcile failed'));
    };
    timer = setInterval(() => void tick(), ctx.cfg.RECONCILE_INTERVAL_MS);
    timer.unref();
  }

  return {
    worker,
    async close() {
      if (timer) clearInterval(timer);
      await worker.close();
    },
  };
}
