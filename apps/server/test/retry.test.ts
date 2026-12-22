import { describe, expect, it } from 'vitest';
import { backoffCeilingMs, backoffDelayMs, nextDelayMs, retryAfterMs, scheduleBounds } from '../src/retry.js';

const policy = { baseMs: 5_000, maxMs: 3_600_000 };

describe('retry schedule', () => {
  it('doubles the ceiling per failed attempt', () => {
    expect([1, 2, 3, 4, 5].map((n) => backoffCeilingMs(n, policy))).toEqual([5_000, 10_000, 20_000, 40_000, 80_000]);
  });

  it('caps at maxMs and never overflows', () => {
    expect(backoffCeilingMs(20, policy)).toBe(3_600_000);
    expect(backoffCeilingMs(10_000, policy)).toBe(3_600_000);
  });

  it('applies equal jitter: delay is within [ceiling/2, ceiling]', () => {
    for (let n = 1; n <= 12; n++) {
      const c = backoffCeilingMs(n, policy);
      expect(backoffDelayMs(n, policy, () => 0)).toBe(c / 2);
      expect(backoffDelayMs(n, policy, () => 0.999999)).toBeLessThanOrEqual(c);
      for (let i = 0; i < 50; i++) {
        const d = backoffDelayMs(n, policy);
        expect(d).toBeGreaterThanOrEqual(c / 2);
        expect(d).toBeLessThanOrEqual(c);
      }
    }
  });

  it('spreads retries from a burst (jitter is not degenerate)', () => {
    const delays = new Set(Array.from({ length: 200 }, () => backoffDelayMs(3, policy)));
    expect(delays.size).toBeGreaterThan(150);
  });

  it('rejects attempt numbers below 1', () => {
    expect(() => backoffCeilingMs(0, policy)).toThrow(RangeError);
  });

  it('parses Retry-After as seconds or an HTTP date', () => {
    expect(retryAfterMs('120')).toBe(120_000);
    const now = Date.parse('2026-01-01T00:00:00Z');
    expect(retryAfterMs('Thu, 01 Jan 2026 00:00:30 GMT', now)).toBe(30_000);
    expect(retryAfterMs('soon')).toBeUndefined();
    expect(retryAfterMs(undefined)).toBeUndefined();
  });

  it('honours Retry-After when longer than backoff, never shorter, never above the cap', () => {
    expect(nextDelayMs(1, policy, 60_000, () => 0)).toBe(60_000);
    expect(nextDelayMs(1, policy, 1_000, () => 0)).toBe(2_500);
    expect(nextDelayMs(1, policy, 10 * 3_600_000, () => 0)).toBe(3_600_000);
  });

  it('exposes the default schedule bounds (8 attempts ≈ 5s … 10m40s)', () => {
    const b = scheduleBounds(8, policy);
    expect(b).toHaveLength(7);
    expect(b[0]).toEqual({ afterAttempt: 1, minMs: 2_500, maxMs: 5_000 });
    expect(b[6]).toEqual({ afterAttempt: 7, minMs: 160_000, maxMs: 320_000 });
    const worstCaseTotal = b.reduce((s, x) => s + x.maxMs, 0);
    expect(worstCaseTotal).toBe(635_000);
  });
});
