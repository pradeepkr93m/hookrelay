import { createHmac, timingSafeEqual } from 'node:crypto';

/** Header carrying `t=<unix seconds>,v1=<hex hmac>[,v1=<hex hmac>...]`. */
export const SIGNATURE_HEADER = 'hookrelay-signature';
/** Stable per-delivery id. The same value is sent on every retry and replay: use it to de-duplicate. */
export const DELIVERY_ID_HEADER = 'hookrelay-delivery-id';
export const EVENT_ID_HEADER = 'hookrelay-event-id';
export const EVENT_TYPE_HEADER = 'hookrelay-event-type';

export const DEFAULT_TOLERANCE_SECONDS = 300;

export type VerifyErrorCode =
  | 'missing_header'
  | 'malformed_header'
  | 'timestamp_out_of_tolerance'
  | 'signature_mismatch';

export class WebhookVerificationError extends Error {
  readonly code: VerifyErrorCode;
  constructor(code: VerifyErrorCode, message: string) {
    super(message);
    this.name = 'WebhookVerificationError';
    this.code = code;
  }
}

export interface VerifyOptions {
  /** Max age (and max clock skew into the future) of the timestamp, in seconds. Default 300. */
  toleranceSeconds?: number;
  /** Override "now" (unix seconds) — for tests. */
  now?: number;
}

export interface ParsedSignature {
  timestamp: number;
  signatures: string[];
}

/** The exact bytes that are signed: `${timestamp}.${rawBody}`. */
export function signedPayload(timestamp: number, body: string | Buffer): Buffer {
  const b = typeof body === 'string' ? Buffer.from(body, 'utf8') : body;
  return Buffer.concat([Buffer.from(`${timestamp}.`, 'utf8'), b]);
}

export function computeSignature(secret: string, timestamp: number, body: string | Buffer): string {
  return createHmac('sha256', secret).update(signedPayload(timestamp, body)).digest('hex');
}

/**
 * Build the signature header value. Pass several secrets during a rotation window:
 * one `v1=` entry is emitted per secret, and receivers accept the message if any matches.
 */
export function sign(body: string | Buffer, secrets: string | string[], timestamp = Math.floor(Date.now() / 1000)): string {
  const list = Array.isArray(secrets) ? secrets : [secrets];
  if (list.length === 0) throw new Error('at least one secret is required');
  return [`t=${timestamp}`, ...list.map((s) => `v1=${computeSignature(s, timestamp, body)}`)].join(',');
}

export function parseSignatureHeader(header: string): ParsedSignature {
  let timestamp: number | undefined;
  const signatures: string[] = [];
  for (const part of header.split(',')) {
    const idx = part.indexOf('=');
    if (idx <= 0) continue;
    const key = part.slice(0, idx).trim();
    const value = part.slice(idx + 1).trim();
    if (key === 't') {
      if (!/^\d{1,12}$/.test(value)) throw new WebhookVerificationError('malformed_header', 'timestamp is not an integer');
      timestamp = Number(value);
    } else if (key === 'v1' && /^[0-9a-f]{64}$/i.test(value)) {
      signatures.push(value.toLowerCase());
    }
    // Unknown schemes (v0, v2, ...) are ignored so the format can evolve.
  }
  if (timestamp === undefined) throw new WebhookVerificationError('malformed_header', 'no timestamp in signature header');
  if (signatures.length === 0) throw new WebhookVerificationError('malformed_header', 'no v1 signature in signature header');
  return { timestamp, signatures };
}

/**
 * Verify a delivery. `body` MUST be the raw request body exactly as received — not re-serialised JSON.
 * Accepts one secret or several (for rotation). Throws WebhookVerificationError on failure, returns the
 * signed timestamp on success.
 */
export function verify(
  body: string | Buffer,
  header: string | string[] | undefined | null,
  secrets: string | string[],
  options: VerifyOptions = {},
): { timestamp: number } {
  const value = Array.isArray(header) ? header[0] : header;
  if (!value) throw new WebhookVerificationError('missing_header', `missing ${SIGNATURE_HEADER} header`);
  const { timestamp, signatures } = parseSignatureHeader(value);

  const tolerance = options.toleranceSeconds ?? DEFAULT_TOLERANCE_SECONDS;
  const now = options.now ?? Math.floor(Date.now() / 1000);
  if (Math.abs(now - timestamp) > tolerance) {
    throw new WebhookVerificationError('timestamp_out_of_tolerance', `timestamp ${timestamp} is outside the ${tolerance}s tolerance`);
  }

  const list = Array.isArray(secrets) ? secrets : [secrets];
  for (const secret of list) {
    const expected = Buffer.from(computeSignature(secret, timestamp, body), 'hex');
    for (const sig of signatures) {
      const given = Buffer.from(sig, 'hex');
      if (given.length === expected.length && timingSafeEqual(given, expected)) return { timestamp };
    }
  }
  throw new WebhookVerificationError('signature_mismatch', 'no signature matched');
}

/** Boolean convenience wrapper around verify(). */
export function isValid(
  body: string | Buffer,
  header: string | string[] | undefined | null,
  secrets: string | string[],
  options?: VerifyOptions,
): boolean {
  try {
    verify(body, header, secrets, options);
    return true;
  } catch {
    return false;
  }
}
