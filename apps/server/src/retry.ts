/**
 * Retry schedule: exponential backoff with "equal jitter".
 *
 *   ceiling(n) = min(maxMs, baseMs * 2^(n-1))      n = failed attempts so far (1-based)
 *   delay(n)   = ceiling/2 + random(0, ceiling/2)
 *
 * Equal jitter keeps a guaranteed minimum wait (so a hot-failing receiver is never hammered)
 * while still spreading retries from a burst of failures across a window instead of
 * synchronising them into a thundering herd.
 */
export interface RetryPolicy {
  baseMs: number;
  maxMs: number;
}

export function backoffCeilingMs(failedAttempts: number, policy: RetryPolicy): number {
  if (failedAttempts < 1) throw new RangeError('failedAttempts must be >= 1');
  // Cap the exponent before it overflows to Infinity.
  const exp = Math.min(failedAttempts - 1, 40);
  return Math.min(policy.maxMs, policy.baseMs * 2 ** exp);
}

export function backoffDelayMs(failedAttempts: number, policy: RetryPolicy, random: () => number = Math.random): number {
  const ceiling = backoffCeilingMs(failedAttempts, policy);
  const half = ceiling / 2;
  return Math.round(half + random() * half);
}

/**
 * Honour a receiver's Retry-After (seconds or HTTP date) on 429/503, but never wait less than our
 * own backoff, and never longer than the policy's cap.
 */
export function retryAfterMs(header: string | null | undefined, now = Date.now()): number | undefined {
  if (!header) return undefined;
  const trimmed = header.trim();
  if (/^\d+$/.test(trimmed)) return Number(trimmed) * 1000;
  const at = Date.parse(trimmed);
  return Number.isNaN(at) ? undefined : Math.max(0, at - now);
}

export function nextDelayMs(
  failedAttempts: number,
  policy: RetryPolicy,
  retryAfter?: number,
  random: () => number = Math.random,
): number {
  const backoff = backoffDelayMs(failedAttempts, policy, random);
  if (retryAfter === undefined) return backoff;
  return Math.min(policy.maxMs, Math.max(backoff, retryAfter));
}

/** The deterministic bounds of the schedule, for docs, the dashboard and tests. */
export function scheduleBounds(maxAttempts: number, policy: RetryPolicy): Array<{ afterAttempt: number; minMs: number; maxMs: number }> {
  const out = [];
  for (let n = 1; n < maxAttempts; n++) {
    const c = backoffCeilingMs(n, policy);
    out.push({ afterAttempt: n, minMs: c / 2, maxMs: c });
  }
  return out;
}
