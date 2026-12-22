export type Status = 'pending' | 'delivering' | 'succeeded' | 'dead';

export interface Endpoint {
  id: string;
  url: string;
  description: string;
  event_types: string[];
  enabled: boolean;
  max_attempts: number;
  rate_limit_per_sec: number;
  pending: number;
  succeeded: number;
  dead: number;
  last_attempt_at: string | null;
  circuit?: { state: 'closed' | 'open' | 'half_open'; windowRequests: number; windowFailures: number; openUntil: number | null };
}

export interface DeliverySummary {
  id: string;
  status: Status;
  attempt_count: number;
  total_attempts: number;
  replay_count: number;
  next_attempt_at: string;
  last_error: string | null;
  last_status_code: number | null;
  created_at: string;
  completed_at: string | null;
  endpoint_id: string;
  endpoint_url: string;
  event_id: string;
  event_type: string;
}

export interface Attempt {
  attempt_no: number;
  round: number;
  started_at: string;
  duration_ms: number;
  outcome: 'success' | 'http_error' | 'timeout' | 'network_error';
  status_code: number | null;
  error: string | null;
  response_snippet: string | null;
  next_retry_at: string | null;
}

export interface DeliveryDetail extends DeliverySummary {
  endpoint: { id: string; url: string; max_attempts: number };
  event: { id: string; type: string; payload: unknown; created_at: string };
  attempts: Attempt[];
}

export interface Stats {
  deliveries: Record<Status, number>;
  queue: Record<string, number>;
}

export class ApiError extends Error {
  constructor(
    readonly status: number,
    message: string,
  ) {
    super(message);
  }
}

export const apiKey = {
  get: () => localStorage.getItem('hookrelay.apiKey') ?? '',
  set: (v: string) => localStorage.setItem('hookrelay.apiKey', v),
};

export async function api<T>(path: string, init: { method?: string; body?: unknown } = {}): Promise<T> {
  const res = await fetch(path, {
    method: init.method ?? 'GET',
    headers: {
      authorization: `Bearer ${apiKey.get()}`,
      ...(init.body !== undefined ? { 'content-type': 'application/json' } : {}),
    },
    body: init.body !== undefined ? JSON.stringify(init.body) : undefined,
  });
  if (!res.ok) {
    const text = await res.text();
    let msg = text;
    try {
      msg = JSON.parse(text).error ?? text;
    } catch {}
    throw new ApiError(res.status, typeof msg === 'string' ? msg : JSON.stringify(msg));
  }
  return (res.status === 204 ? undefined : await res.json()) as T;
}
