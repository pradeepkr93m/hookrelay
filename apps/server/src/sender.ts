import { DELIVERY_ID_HEADER, EVENT_ID_HEADER, EVENT_TYPE_HEADER, SIGNATURE_HEADER, sign } from '@hookrelay/verify';
import type { AttemptOutcome, DeliveryRow, EndpointRow, EventRow } from './repo.js';

export interface SendResult {
  outcome: AttemptOutcome;
  statusCode?: number;
  error?: string;
  responseSnippet?: string;
  retryAfter?: string | null;
  durationMs: number;
  startedAt: Date;
}

const SNIPPET_BYTES = 1024;
const USER_AGENT = 'HookRelay/0.1 (+https://github.com/pradeepkr93m/hookrelay)';

/** The body is rebuilt identically on every attempt (jsonb normalises key order), so retries carry the same bytes. */
export function renderBody(event: EventRow): string {
  return JSON.stringify({ id: event.id, type: event.type, created_at: new Date(event.created_at).toISOString(), data: event.payload });
}

async function readSnippet(res: Response): Promise<string> {
  if (!res.body) return '';
  const reader = res.body.getReader();
  const chunks: Uint8Array[] = [];
  let size = 0;
  try {
    while (size < SNIPPET_BYTES) {
      const { done, value } = await reader.read();
      if (done) break;
      chunks.push(value);
      size += value.byteLength;
    }
  } finally {
    // Do not download a huge response just to log 1 KB of it.
    await reader.cancel().catch(() => {});
  }
  return Buffer.concat(chunks).subarray(0, SNIPPET_BYTES).toString('utf8');
}

export async function send(endpoint: EndpointRow, delivery: DeliveryRow, event: EventRow, timeoutMs: number): Promise<SendResult> {
  const body = renderBody(event);
  const startedAt = new Date();
  const t0 = performance.now();
  const done = (r: Omit<SendResult, 'durationMs' | 'startedAt'>): SendResult => ({ ...r, startedAt, durationMs: Math.round(performance.now() - t0) });
  try {
    const res = await fetch(endpoint.url, {
      method: 'POST',
      body,
      redirect: 'manual', // a redirect is a misconfiguration, not a success
      signal: AbortSignal.timeout(timeoutMs),
      headers: {
        'content-type': 'application/json',
        'user-agent': USER_AGENT,
        [SIGNATURE_HEADER]: sign(body, endpoint.secret),
        [DELIVERY_ID_HEADER]: delivery.id,
        [EVENT_ID_HEADER]: event.id,
        [EVENT_TYPE_HEADER]: event.type,
        'hookrelay-attempt': String(delivery.total_attempts + 1),
      },
    });
    const snippet = await readSnippet(res);
    if (res.status >= 200 && res.status < 300) return done({ outcome: 'success', statusCode: res.status, responseSnippet: snippet });
    return done({ outcome: 'http_error', statusCode: res.status, responseSnippet: snippet, error: `HTTP ${res.status}`, retryAfter: res.headers.get('retry-after') });
  } catch (err) {
    const e = err as Error & { cause?: { code?: string; message?: string } };
    if (e.name === 'TimeoutError' || e.name === 'AbortError') return done({ outcome: 'timeout', error: `timed out after ${timeoutMs}ms` });
    const detail = e.cause?.code ?? e.cause?.message ?? e.message;
    return done({ outcome: 'network_error', error: `network error: ${detail}` });
  }
}
