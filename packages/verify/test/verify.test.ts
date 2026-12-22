import { describe, expect, it } from 'vitest';
import { computeSignature, isValid, parseSignatureHeader, sign, verify, WebhookVerificationError } from '../src/index.js';

const secret = 'whsec_test_123';
const body = JSON.stringify({ id: 'evt_1', amount: 1000 });
const t = 1_700_000_000;

function code(fn: () => unknown): string | undefined {
  try {
    fn();
  } catch (e) {
    return e instanceof WebhookVerificationError ? e.code : 'other';
  }
  return undefined;
}

describe('sign', () => {
  it('produces t=<ts>,v1=<hex> over "<ts>.<body>"', () => {
    const header = sign(body, secret, t);
    expect(header).toMatch(/^t=1700000000,v1=[0-9a-f]{64}$/);
    expect(header.split('v1=')[1]).toBe(computeSignature(secret, t, body));
  });

  it('matches a known HMAC-SHA256 vector', () => {
    // echo -n '1700000000.hello' | openssl dgst -sha256 -hmac key
    expect(computeSignature('key', t, 'hello')).toBe('4d583a269f4f276a3fa80ff31b5a01879a848096983222a17893d198418939aa');
  });

  it('emits one v1 per secret for rotation', () => {
    const header = sign(body, ['old', 'new'], t);
    expect(parseSignatureHeader(header).signatures).toHaveLength(2);
  });
});

describe('verify', () => {
  it('accepts a valid signature', () => {
    expect(verify(body, sign(body, secret, t), secret, { now: t + 10 })).toEqual({ timestamp: t });
  });

  it('accepts Buffer bodies identical to string bodies', () => {
    expect(isValid(Buffer.from(body), sign(body, secret, t), secret, { now: t })).toBe(true);
  });

  it('rejects a tampered body', () => {
    expect(code(() => verify(body + ' ', sign(body, secret, t), secret, { now: t }))).toBe('signature_mismatch');
  });

  it('rejects the wrong secret', () => {
    expect(code(() => verify(body, sign(body, 'other', t), secret, { now: t }))).toBe('signature_mismatch');
  });

  it('rejects a replayed (old) timestamp', () => {
    expect(code(() => verify(body, sign(body, secret, t), secret, { now: t + 301 }))).toBe('timestamp_out_of_tolerance');
  });

  it('rejects a timestamp too far in the future', () => {
    expect(code(() => verify(body, sign(body, secret, t + 301), secret, { now: t }))).toBe('timestamp_out_of_tolerance');
  });

  it('rejects a re-signed timestamp with the old signature (timestamp is covered by the HMAC)', () => {
    const sig = computeSignature(secret, t, body);
    expect(code(() => verify(body, `t=${t + 100},v1=${sig}`, secret, { now: t + 100 }))).toBe('signature_mismatch');
  });

  it('honours a custom tolerance', () => {
    expect(isValid(body, sign(body, secret, t), secret, { now: t + 30, toleranceSeconds: 10 })).toBe(false);
  });

  it('accepts if any of several secrets matches (rotation on the receiver side)', () => {
    expect(isValid(body, sign(body, 'new', t), ['old', 'new'], { now: t })).toBe(true);
  });

  it('accepts if any of several signatures matches (rotation on the sender side)', () => {
    expect(isValid(body, sign(body, ['retired', secret], t), secret, { now: t })).toBe(true);
  });

  it('reports missing and malformed headers', () => {
    expect(code(() => verify(body, undefined, secret))).toBe('missing_header');
    expect(code(() => verify(body, 'v1=abc', secret))).toBe('malformed_header');
    expect(code(() => verify(body, `t=${t}`, secret, { now: t }))).toBe('malformed_header');
    expect(code(() => verify(body, `t=abc,v1=${'0'.repeat(64)}`, secret))).toBe('malformed_header');
  });

  it('ignores unknown signature schemes', () => {
    const header = `${sign(body, secret, t)},v2=whatever`;
    expect(isValid(body, header, secret, { now: t })).toBe(true);
  });
});
