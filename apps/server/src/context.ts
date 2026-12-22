import type { Queue } from 'bullmq';
import type { Redis } from 'ioredis';
import pino, { type Logger } from 'pino';
import type { Config } from './config.js';
import { createPool, migrate, type Pool } from './db.js';
import { createQueue, type DeliveryJob } from './queue.js';
import { createRedis, EndpointGuards } from './redis.js';

export interface Context {
  cfg: Config;
  db: Pool;
  redis: Redis;
  queue: Queue<DeliveryJob>;
  guards: EndpointGuards;
  log: Logger;
  close(): Promise<void>;
}

export async function createContext(cfg: Config, opts: { name: string; migrate?: boolean; queuePrefix?: string }): Promise<Context> {
  const log = pino({ name: opts.name, level: cfg.LOG_LEVEL });
  const db = createPool(cfg.DATABASE_URL, cfg.DB_POOL_MAX);
  if (opts.migrate) await migrate(db, log);
  const redis = createRedis(cfg.REDIS_URL);
  const queue = createQueue(redis, opts.queuePrefix);
  return {
    cfg,
    db,
    redis,
    queue,
    guards: new EndpointGuards(redis),
    log,
    async close() {
      await queue.close();
      redis.disconnect();
      await db.end();
    },
  };
}
