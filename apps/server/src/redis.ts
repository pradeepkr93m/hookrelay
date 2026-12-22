import { Redis } from 'ioredis';

export function createRedis(url: string): Redis {
  // BullMQ requires maxRetriesPerRequest: null on connections it uses for blocking commands.
  return new Redis(url, { maxRetriesPerRequest: null, enableReadyCheck: true });
}

// Both scripts read the clock from Redis (TIME) so that worker clock skew cannot skew limits.
const NOW_MS = `local __t = redis.call('TIME'); local now = tonumber(__t[1]) * 1000 + math.floor(tonumber(__t[2]) / 1000)`;

/**
 * Token bucket. Capacity = rate (one second of burst). Returns 0 if a token was taken, otherwise
 * the milliseconds until one will be available.
 */
const RATE_LIMIT_LUA = `
${NOW_MS}
local rate = tonumber(ARGV[1])
local burst = rate
local b = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(b[1]) or burst
local ts = tonumber(b[2]) or now
tokens = math.min(burst, tokens + (now - ts) * rate / 1000)
local wait = 0
if tokens >= 1 then
  tokens = tokens - 1
else
  wait = math.ceil((1 - tokens) * 1000 / rate)
end
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', now)
redis.call('PEXPIRE', KEYS[1], 5000)
return wait
`;

/**
 * Circuit breaker gate. closed -> allow. open and cooling down -> deny with wait.
 * Cooldown elapsed -> half-open: exactly one probe is let through (guarded by a probe lease,
 * ARGV[1] ms); everyone else waits for the probe's verdict.
 * Returns { allowed (0|1), waitMs, state }.
 */
const BREAKER_ALLOW_LUA = `
${NOW_MS}
local h = redis.call('HMGET', KEYS[1], 'state', 'open_until', 'probe_until')
local state = h[1] or 'closed'
if state == 'closed' then return {1, 0, 'closed'} end
local openUntil = tonumber(h[2]) or 0
if now < openUntil then return {0, openUntil - now, 'open'} end
local probeUntil = tonumber(h[3]) or 0
-- Re-check soon: the probe usually finishes long before its lease expires.
if now < probeUntil then return {0, math.min(probeUntil - now, 1000), 'half_open'} end
redis.call('HSET', KEYS[1], 'state', 'half_open', 'probe_until', now + tonumber(ARGV[1]))
return {1, 0, 'half_open'}
`;

/**
 * Record an attempt's result.
 *  - open / half-open: a success (the probe) closes the breaker; a failure re-opens it for a new cooldown.
 *  - closed: count results in a tumbling window; open when, with at least MIN_REQUESTS in the window,
 *    the failure rate reaches RATE. A failure *rate* rather than N consecutive failures, because with
 *    dozens of concurrent deliveries a merely degraded endpoint produces long failure streaks by chance.
 * ARGV: success (1|0), minRequests, rate (0..1), windowMs, cooldownMs. Returns the new state.
 */
const BREAKER_RECORD_LUA = `
${NOW_MS}
local success = ARGV[1] == '1'
local minRequests = tonumber(ARGV[2])
local rate = tonumber(ARGV[3])
local windowMs = tonumber(ARGV[4])
local cooldown = tonumber(ARGV[5])
local h = redis.call('HMGET', KEYS[1], 'state', 'win_start', 'win_total', 'win_fail')
local state = h[1] or 'closed'
if state ~= 'closed' then
  if success then
    redis.call('DEL', KEYS[1])
    return 'closed'
  end
  redis.call('HSET', KEYS[1], 'state', 'open', 'open_until', now + cooldown, 'probe_until', 0)
  redis.call('EXPIRE', KEYS[1], 86400)
  return 'open'
end
local winStart = tonumber(h[2]) or 0
local total = tonumber(h[3]) or 0
local fail = tonumber(h[4]) or 0
if now - winStart >= windowMs then
  winStart = now
  total = 0
  fail = 0
end
total = total + 1
if not success then fail = fail + 1 end
redis.call('EXPIRE', KEYS[1], 86400)
if total >= minRequests and fail / total >= rate then
  redis.call('HSET', KEYS[1], 'state', 'open', 'open_until', now + cooldown, 'probe_until', 0, 'win_start', now, 'win_total', 0, 'win_fail', 0)
  return 'open'
end
redis.call('HSET', KEYS[1], 'win_start', winStart, 'win_total', total, 'win_fail', fail)
return 'closed'
`;

export interface BreakerPolicy {
  minRequests: number;
  failureRate: number;
  windowMs: number;
  cooldownMs: number;
}

export type BreakerState = 'closed' | 'open' | 'half_open';
export interface BreakerSnapshot {
  state: BreakerState;
  windowRequests: number;
  windowFailures: number;
  openUntil: number | null;
}

export class EndpointGuards {
  constructor(private readonly redis: Redis) {}

  private key(kind: string, endpointId: string) {
    return `hookrelay:${kind}:{${endpointId}}`;
  }

  /** 0 = go; otherwise ms to wait. */
  async takeToken(endpointId: string, ratePerSec: number): Promise<number> {
    return Number(await this.redis.eval(RATE_LIMIT_LUA, 1, this.key('rl', endpointId), ratePerSec));
  }

  async breakerAllow(endpointId: string, probeLeaseMs: number): Promise<{ allowed: boolean; waitMs: number; state: BreakerState }> {
    const [allowed, waitMs, state] = (await this.redis.eval(BREAKER_ALLOW_LUA, 1, this.key('cb', endpointId), probeLeaseMs)) as [number, number, BreakerState];
    return { allowed: allowed === 1, waitMs: Number(waitMs), state };
  }

  async breakerRecord(endpointId: string, success: boolean, p: BreakerPolicy): Promise<BreakerState> {
    return (await this.redis.eval(
      BREAKER_RECORD_LUA,
      1,
      this.key('cb', endpointId),
      success ? '1' : '0',
      p.minRequests,
      p.failureRate,
      p.windowMs,
      p.cooldownMs,
    )) as BreakerState;
  }

  async breakerSnapshot(endpointIds: string[]): Promise<Record<string, BreakerSnapshot>> {
    const out: Record<string, BreakerSnapshot> = {};
    if (endpointIds.length === 0) return out;
    const pipe = this.redis.pipeline();
    for (const id of endpointIds) pipe.hgetall(this.key('cb', id));
    const res = (await pipe.exec()) ?? [];
    endpointIds.forEach((id, i) => {
      const h = (res[i]?.[1] ?? {}) as Record<string, string>;
      const openUntil = h.open_until ? Number(h.open_until) : null;
      let state = (h.state as BreakerState | undefined) ?? 'closed';
      if (state === 'open' && openUntil !== null && openUntil <= Date.now()) state = 'half_open';
      out[id] = { state, windowRequests: Number(h.win_total ?? 0), windowFailures: Number(h.win_fail ?? 0), openUntil };
    });
    return out;
  }
}
