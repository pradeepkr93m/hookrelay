import { randomBytes } from 'node:crypto';
import type pg from 'pg';

export type DeliveryStatus = 'pending' | 'delivering' | 'succeeded' | 'dead';
export type AttemptOutcome = 'success' | 'http_error' | 'timeout' | 'network_error';

export interface EndpointRow {
  id: string;
  url: string;
  description: string;
  secret: string;
  event_types: string[];
  enabled: boolean;
  max_attempts: number;
  rate_limit_per_sec: number;
  created_at: Date;
  updated_at: Date;
}

export interface DeliveryRow {
  id: string;
  event_id: string;
  endpoint_id: string;
  status: DeliveryStatus;
  attempt_count: number;
  total_attempts: number;
  replay_count: number;
  next_attempt_at: Date;
  lease_until: Date | null;
  last_error: string | null;
  last_status_code: number | null;
  created_at: Date;
  updated_at: Date;
  completed_at: Date | null;
}

export interface EventRow {
  id: string;
  type: string;
  payload: unknown;
  idempotency_key: string | null;
  created_at: Date;
}

export function newSecret(): string {
  return `whsec_${randomBytes(24).toString('base64url')}`;
}

// ---------- endpoints ----------

export async function createEndpoint(
  db: pg.Pool,
  e: { url: string; description: string; event_types: string[]; max_attempts: number; rate_limit_per_sec: number; secret?: string },
): Promise<EndpointRow> {
  const { rows } = await db.query<EndpointRow>(
    `INSERT INTO endpoints (url, description, secret, event_types, max_attempts, rate_limit_per_sec)
     VALUES ($1, $2, $3, $4, $5, $6) RETURNING *`,
    [e.url, e.description, e.secret ?? newSecret(), e.event_types, e.max_attempts, e.rate_limit_per_sec],
  );
  return rows[0]!;
}

export async function updateEndpoint(
  db: pg.Pool,
  id: string,
  patch: Partial<Pick<EndpointRow, 'url' | 'description' | 'event_types' | 'enabled' | 'max_attempts' | 'rate_limit_per_sec' | 'secret'>>,
): Promise<EndpointRow | undefined> {
  const keys = Object.keys(patch) as Array<keyof typeof patch>;
  if (keys.length === 0) return getEndpoint(db, id);
  const sets = keys.map((k, i) => `${k} = $${i + 2}`).join(', ');
  const { rows } = await db.query<EndpointRow>(`UPDATE endpoints SET ${sets}, updated_at = now() WHERE id = $1 RETURNING *`, [
    id,
    ...keys.map((k) => patch[k]),
  ]);
  return rows[0];
}

export async function getEndpoint(db: pg.Pool, id: string): Promise<EndpointRow | undefined> {
  const { rows } = await db.query<EndpointRow>('SELECT * FROM endpoints WHERE id = $1', [id]);
  return rows[0];
}

export async function deleteEndpoint(db: pg.Pool, id: string): Promise<boolean> {
  const { rowCount } = await db.query('DELETE FROM endpoints WHERE id = $1', [id]);
  return (rowCount ?? 0) > 0;
}

export async function listEndpointsWithStats(db: pg.Pool) {
  const { rows } = await db.query<
    Omit<EndpointRow, 'secret'> & { pending: number; succeeded: number; dead: number; last_attempt_at: Date | null }
  >(
    `SELECT e.id, e.url, e.description, e.event_types, e.enabled, e.max_attempts, e.rate_limit_per_sec, e.created_at, e.updated_at,
            count(d.*) FILTER (WHERE d.status IN ('pending','delivering')) AS pending,
            count(d.*) FILTER (WHERE d.status = 'succeeded') AS succeeded,
            count(d.*) FILTER (WHERE d.status = 'dead') AS dead,
            max(d.updated_at) AS last_attempt_at
       FROM endpoints e LEFT JOIN deliveries d ON d.endpoint_id = e.id
      GROUP BY e.id ORDER BY e.created_at DESC`,
  );
  return rows;
}

// ---------- events ----------

/**
 * Store an event and fan it out to every enabled, subscribed endpoint in ONE transaction. Queue jobs
 * are created after commit; if the process dies in between, the reconciler finds the pending rows.
 */
export async function ingestEvent(
  db: pg.Pool,
  e: { type: string; payload: unknown; idempotency_key?: string | undefined },
): Promise<{ event: EventRow; deliveries: Array<{ id: string; replay_count: number; endpoint_id: string }>; duplicate: boolean }> {
  const client = await db.connect();
  try {
    await client.query('BEGIN');
    const ins = await client.query<EventRow>(
      `INSERT INTO events (type, payload, idempotency_key) VALUES ($1, $2, $3)
       ON CONFLICT (idempotency_key) DO NOTHING RETURNING *`,
      [e.type, JSON.stringify(e.payload), e.idempotency_key ?? null],
    );
    if (ins.rows.length === 0) {
      await client.query('ROLLBACK');
      const existing = await db.query<EventRow>('SELECT * FROM events WHERE idempotency_key = $1', [e.idempotency_key]);
      const ds = await db.query<{ id: string; replay_count: number; endpoint_id: string }>(
        'SELECT id, replay_count, endpoint_id FROM deliveries WHERE event_id = $1',
        [existing.rows[0]!.id],
      );
      return { event: existing.rows[0]!, deliveries: ds.rows, duplicate: true };
    }
    const event = ins.rows[0]!;
    const ds = await client.query<{ id: string; replay_count: number; endpoint_id: string }>(
      `INSERT INTO deliveries (event_id, endpoint_id)
       SELECT $1, e.id FROM endpoints e
        WHERE e.enabled
          AND EXISTS (SELECT 1 FROM unnest(e.event_types) p
                       WHERE p = '*' OR p = $2 OR (right(p, 2) = '.*' AND starts_with($2, left(p, -1))))
       RETURNING id, replay_count, endpoint_id`,
      [event.id, event.type],
    );
    await client.query('COMMIT');
    return { event, deliveries: ds.rows, duplicate: false };
  } catch (err) {
    await client.query('ROLLBACK').catch(() => {});
    throw err;
  } finally {
    client.release();
  }
}

// ---------- deliveries (worker side) ----------

export interface DeliveryWork {
  delivery: DeliveryRow;
  endpoint: EndpointRow;
  event: EventRow;
}

export async function loadWork(db: pg.Pool, deliveryId: string): Promise<DeliveryWork | undefined> {
  const { rows } = await db.query<{ d: DeliveryRow; e: EndpointRow; ev: EventRow }>(
    `SELECT to_jsonb(d.*) AS d, to_jsonb(e.*) AS e, to_jsonb(ev.*) AS ev
       FROM deliveries d JOIN endpoints e ON e.id = d.endpoint_id JOIN events ev ON ev.id = d.event_id
      WHERE d.id = $1`,
    [deliveryId],
  );
  const r = rows[0];
  if (!r) return undefined;
  const dates = <T extends object>(o: T, keys: string[]) => {
    for (const k of keys) {
      const v = (o as Record<string, unknown>)[k];
      if (typeof v === 'string') (o as Record<string, unknown>)[k] = new Date(v);
    }
    return o;
  };
  return {
    delivery: dates(r.d, ['next_attempt_at', 'lease_until', 'created_at', 'updated_at', 'completed_at']),
    endpoint: dates(r.e, ['created_at', 'updated_at']),
    event: dates(r.ev, ['created_at']),
  };
}

/**
 * Take a lease on a delivery. Succeeds only if it is pending, or if a previous worker's lease
 * has expired (that worker crashed or hung). Exactly one worker wins.
 */
export async function claim(db: pg.Pool, deliveryId: string, leaseMs: number): Promise<DeliveryRow | undefined> {
  const { rows } = await db.query<DeliveryRow>(
    `UPDATE deliveries SET status = 'delivering', lease_until = now() + $2 * interval '1 millisecond', updated_at = now()
      WHERE id = $1 AND (status = 'pending' OR (status = 'delivering' AND lease_until < now()))
      RETURNING *`,
    [deliveryId, leaseMs],
  );
  return rows[0];
}

/** Postpone without consuming an attempt (rate limit, open breaker, disabled endpoint). */
export async function postpone(db: pg.Pool, deliveryId: string, delayMs: number, reason: string): Promise<void> {
  await db.query(
    `UPDATE deliveries SET next_attempt_at = now() + $2 * interval '1 millisecond', updated_at = now(),
            last_error = CASE WHEN $3 = 'rate_limited' THEN last_error ELSE $3 END
      WHERE id = $1 AND status = 'pending'`,
    [deliveryId, delayMs, reason],
  );
}

export interface AttemptRecord {
  startedAt: Date;
  durationMs: number;
  outcome: AttemptOutcome;
  statusCode?: number | undefined;
  error?: string | undefined;
  responseSnippet?: string | undefined;
  /** What happens next: succeeded, retry at a time, or dead. */
  next: { status: 'succeeded' } | { status: 'dead' } | { status: 'pending'; retryInMs: number };
}

export async function recordAttempt(db: pg.Pool, d: DeliveryRow, a: AttemptRecord): Promise<void> {
  const client = await db.connect();
  try {
    await client.query('BEGIN');
    const nextRetryAt = a.next.status === 'pending' ? new Date(Date.now() + a.next.retryInMs) : null;
    await client.query(
      `INSERT INTO delivery_attempts (delivery_id, attempt_no, round, started_at, duration_ms, outcome, status_code, error, response_snippet, next_retry_at)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
      [d.id, d.total_attempts + 1, d.replay_count, a.startedAt, a.durationMs, a.outcome, a.statusCode ?? null, a.error ?? null, a.responseSnippet ?? null, nextRetryAt],
    );
    await client.query(
      `UPDATE deliveries
          SET attempt_count = attempt_count + 1, total_attempts = total_attempts + 1,
              status = $2, next_attempt_at = COALESCE($3, next_attempt_at), lease_until = NULL,
              last_error = $4, last_status_code = $5, updated_at = now(),
              completed_at = CASE WHEN $2 IN ('succeeded','dead') THEN now() ELSE NULL END
        WHERE id = $1`,
      [d.id, a.next.status, nextRetryAt, a.outcome === 'success' ? null : (a.error ?? `HTTP ${a.statusCode}`), a.statusCode ?? null],
    );
    await client.query('COMMIT');
  } catch (err) {
    await client.query('ROLLBACK').catch(() => {});
    throw err;
  } finally {
    client.release();
  }
}

/** Deliveries whose queue job may have been lost: overdue pending rows and expired leases. */
export async function findOrphans(db: pg.Pool, graceMs: number, limit: number): Promise<Array<{ id: string; replay_count: number }>> {
  const { rows } = await db.query<{ id: string; replay_count: number }>(
    `SELECT id, replay_count FROM deliveries
      WHERE (status = 'pending' AND next_attempt_at < now() - $1 * interval '1 millisecond')
         OR (status = 'delivering' AND lease_until < now())
      ORDER BY next_attempt_at LIMIT $2`,
    [graceMs, limit],
  );
  return rows;
}

// ---------- deliveries (API side) ----------

export async function listDeliveries(
  db: pg.Pool,
  f: { status?: DeliveryStatus | undefined; endpoint_id?: string | undefined; event_type?: string | undefined; before?: Date | undefined; limit: number },
) {
  const where: string[] = [];
  const args: unknown[] = [];
  const add = (sql: string, v: unknown) => {
    args.push(v);
    where.push(sql.replace('?', `$${args.length}`));
  };
  if (f.status) add('d.status = ?', f.status);
  if (f.endpoint_id) add('d.endpoint_id = ?', f.endpoint_id);
  if (f.event_type) add('ev.type = ?', f.event_type);
  if (f.before) add('d.created_at < ?', f.before);
  args.push(f.limit);
  const { rows } = await db.query(
    `SELECT d.id, d.status, d.attempt_count, d.total_attempts, d.replay_count, d.next_attempt_at, d.last_error, d.last_status_code,
            d.created_at, d.updated_at, d.completed_at, d.endpoint_id, e.url AS endpoint_url, d.event_id, ev.type AS event_type
       FROM deliveries d JOIN endpoints e ON e.id = d.endpoint_id JOIN events ev ON ev.id = d.event_id
      ${where.length ? `WHERE ${where.join(' AND ')}` : ''}
      ORDER BY d.created_at DESC LIMIT $${args.length}`,
    args,
  );
  return rows;
}

export async function getDeliveryDetail(db: pg.Pool, id: string) {
  const work = await loadWork(db, id);
  if (!work) return undefined;
  const { rows: attempts } = await db.query(
    `SELECT attempt_no, round, started_at, duration_ms, outcome, status_code, error, response_snippet, next_retry_at
       FROM delivery_attempts WHERE delivery_id = $1 ORDER BY attempt_no`,
    [id],
  );
  const { secret: _secret, ...endpoint } = work.endpoint;
  return { ...work.delivery, endpoint, event: work.event, attempts };
}

const REPLAYABLE = `status IN ('succeeded','dead')`;
const REPLAY_SET = `status = 'pending', attempt_count = 0, replay_count = replay_count + 1, next_attempt_at = now(),
                    lease_until = NULL, completed_at = NULL, updated_at = now()`;

/** Replay one terminal delivery. Returns undefined if it does not exist or is still in flight. */
export async function replayOne(db: pg.Pool, id: string): Promise<{ id: string; replay_count: number } | undefined> {
  const { rows } = await db.query<{ id: string; replay_count: number }>(
    `UPDATE deliveries SET ${REPLAY_SET} WHERE id = $1 AND ${REPLAYABLE} RETURNING id, replay_count`,
    [id],
  );
  return rows[0];
}

export async function replayBulk(
  db: pg.Pool,
  f: { ids?: string[] | undefined; status: 'dead' | 'succeeded'; endpoint_id?: string | undefined; since?: Date | undefined; limit: number },
): Promise<Array<{ id: string; replay_count: number }>> {
  const where = [`status = $1`];
  const args: unknown[] = [f.status];
  if (f.ids?.length) {
    args.push(f.ids);
    where.push(`id = ANY($${args.length}::uuid[])`);
  }
  if (f.endpoint_id) {
    args.push(f.endpoint_id);
    where.push(`endpoint_id = $${args.length}`);
  }
  if (f.since) {
    args.push(f.since);
    where.push(`created_at >= $${args.length}`);
  }
  args.push(f.limit);
  const { rows } = await db.query<{ id: string; replay_count: number }>(
    `UPDATE deliveries SET ${REPLAY_SET}
      WHERE id IN (SELECT id FROM deliveries WHERE ${where.join(' AND ')} ORDER BY created_at LIMIT $${args.length} FOR UPDATE SKIP LOCKED)
        AND ${REPLAYABLE}
      RETURNING id, replay_count`,
    args,
  );
  return rows;
}

export async function statusCounts(db: pg.Pool): Promise<Record<DeliveryStatus, number>> {
  const { rows } = await db.query<{ status: DeliveryStatus; n: number }>('SELECT status, count(*) AS n FROM deliveries GROUP BY status');
  const out: Record<DeliveryStatus, number> = { pending: 0, delivering: 0, succeeded: 0, dead: 0 };
  for (const r of rows) out[r.status] = r.n;
  return out;
}
