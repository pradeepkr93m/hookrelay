import { Queue } from 'bullmq';
import type { Redis } from 'ioredis';

export const QUEUE_NAME = 'deliveries';

export interface DeliveryJob {
  deliveryId: string;
}

export function createQueue(connection: Redis, prefix = 'hookrelay'): Queue<DeliveryJob> {
  return new Queue<DeliveryJob>(QUEUE_NAME, { connection, prefix });
}

/**
 * One queue job per delivery *round* (the original send, then one per replay). The job id is
 * deterministic, so enqueueing twice — from the API, the reconciler or a replay racing a
 * retry — is a no-op while the job exists. Postgres remains the source of truth; the queue is a
 * schedule that the reconciler can rebuild.
 */
export function jobId(deliveryId: string, replayCount: number): string {
  return `${deliveryId}.r${replayCount}`;
}

export async function enqueue(queue: Queue<DeliveryJob>, rows: Array<{ id: string; replay_count: number }>, delayMs = 0): Promise<void> {
  if (rows.length === 0) return;
  await queue.addBulk(
    rows.map((r) => ({
      name: 'deliver',
      data: { deliveryId: r.id },
      opts: { jobId: jobId(r.id, r.replay_count), delay: delayMs, removeOnComplete: true, removeOnFail: true },
    })),
  );
}
