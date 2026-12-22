import { z } from 'zod';

const num = (def: number) => z.coerce.number().finite().default(def);

const schema = z.object({
  DATABASE_URL: z.string().default('postgres://hookrelay:hookrelay@localhost:5432/hookrelay'),
  REDIS_URL: z.string().default('redis://localhost:6379'),
  PORT: num(3000),
  HOST: z.string().default('0.0.0.0'),
  WORKER_METRICS_PORT: num(9465),
  /** Bearer token for /v1. Empty disables auth (local dev only). */
  API_KEY: z.string().default(''),
  /** Path to the built dashboard. Served at / when present. */
  DASHBOARD_DIR: z.string().default(''),
  LOG_LEVEL: z.string().default('info'),
  /**
   * Postgres connections per process. Deliberately NOT derived from WORKER_CONCURRENCY: a delivery
   * holds a connection only for its short queries, never while waiting on the receiver's HTTP response.
   */
  DB_POOL_MAX: num(20),

  // Delivery behaviour (defaults for new endpoints; most are per-endpoint overridable).
  DEFAULT_MAX_ATTEMPTS: num(8),
  RETRY_BASE_MS: num(5_000),
  RETRY_MAX_MS: num(60 * 60 * 1000),
  DELIVERY_TIMEOUT_MS: num(10_000),
  DEFAULT_RATE_LIMIT_PER_SEC: num(50),
  /** Open an endpoint's breaker when >= this share of attempts fail ... */
  BREAKER_FAILURE_RATE: num(0.5),
  /** ... with at least this many attempts in the current window ... */
  BREAKER_MIN_REQUESTS: num(20),
  BREAKER_WINDOW_MS: num(10_000),
  /** ... then let one probe through after this long. */
  BREAKER_COOLDOWN_MS: num(30_000),
  WORKER_CONCURRENCY: num(50),
  /** How often the reconciler sweeps Postgres for deliveries whose queue job was lost. */
  RECONCILE_INTERVAL_MS: num(10_000),
  /** A pending delivery this overdue (or a lease this expired) is re-enqueued. */
  RECONCILE_GRACE_MS: num(15_000),
});

export type Config = z.infer<typeof schema>;

export function loadConfig(env: NodeJS.ProcessEnv = process.env): Config {
  return schema.parse(env);
}
