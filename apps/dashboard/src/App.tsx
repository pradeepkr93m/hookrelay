import { useCallback, useEffect, useState } from 'react';
import { api, ApiError, apiKey, type Attempt, type DeliveryDetail, type DeliverySummary, type Endpoint, type Stats, type Status } from './api';

type Route = { view: 'endpoints' } | { view: 'deliveries'; status?: Status; endpointId?: string } | { view: 'dlq' } | { view: 'delivery'; id: string };

function parseHash(): Route {
  const [path = '', query = ''] = location.hash.replace(/^#\/?/, '').split('?');
  const q = new URLSearchParams(query);
  const [view, id] = path.split('/');
  if (view === 'deliveries' && id) return { view: 'delivery', id };
  if (view === 'deliveries') return { view: 'deliveries', status: (q.get('status') as Status) || undefined, endpointId: q.get('endpoint') || undefined };
  if (view === 'dlq') return { view: 'dlq' };
  return { view: 'endpoints' };
}

const go = (hash: string) => (location.hash = hash);

/** Poll a loader every `ms` while mounted. */
function usePoll<T>(load: () => Promise<T>, deps: unknown[], ms = 2000) {
  const [data, setData] = useState<T>();
  const [error, setError] = useState<ApiError | Error>();
  const refresh = useCallback(() => load().then(setData, setError), deps); // eslint-disable-line react-hooks/exhaustive-deps
  useEffect(() => {
    void refresh();
    const t = setInterval(refresh, ms);
    return () => clearInterval(t);
  }, [refresh, ms]);
  return { data, error, refresh };
}

const ago = (iso: string | null) => {
  if (!iso) return '—';
  const s = Math.round((Date.now() - new Date(iso).getTime()) / 1000);
  if (s < 0) return `in ${fmtDur(-s * 1000)}`;
  return `${fmtDur(s * 1000)} ago`;
};
const fmtDur = (ms: number) => (ms < 1000 ? `${ms}ms` : ms < 60_000 ? `${(ms / 1000).toFixed(1)}s` : ms < 3_600_000 ? `${Math.round(ms / 60_000)}m` : `${(ms / 3_600_000).toFixed(1)}h`);

function Badge({ kind, children }: { kind: string; children: React.ReactNode }) {
  return <span className={`badge badge-${kind}`}>{children}</span>;
}

export function App() {
  const [route, setRoute] = useState(parseHash);
  const [key, setKey] = useState(apiKey.get());
  useEffect(() => {
    const on = () => setRoute(parseHash());
    window.addEventListener('hashchange', on);
    return () => window.removeEventListener('hashchange', on);
  }, []);

  const stats = usePoll(() => api<Stats>('/v1/stats'), [key]);
  const unauthorized = stats.error instanceof ApiError && stats.error.status === 401;

  return (
    <div className="shell">
      <header>
        <div className="brand">
          <span className="logo">⇢</span> HookRelay
        </div>
        <nav>
          <a className={route.view === 'endpoints' ? 'active' : ''} href="#/endpoints">Endpoints</a>
          <a className={route.view === 'deliveries' || route.view === 'delivery' ? 'active' : ''} href="#/deliveries">Deliveries</a>
          <a className={route.view === 'dlq' ? 'active' : ''} href="#/dlq">
            Dead letters {stats.data && stats.data.deliveries.dead > 0 && <Badge kind="dead">{stats.data.deliveries.dead}</Badge>}
          </a>
        </nav>
        <label className="key">
          API key
          <input
            type="password"
            value={key}
            onChange={(e) => {
              apiKey.set(e.target.value);
              setKey(e.target.value);
            }}
            placeholder="HOOKRELAY_API_KEY"
          />
        </label>
      </header>

      {stats.data && (
        <section className="stats">
          <Stat label="In flight" value={stats.data.deliveries.pending + stats.data.deliveries.delivering} />
          <Stat label="Succeeded" value={stats.data.deliveries.succeeded} />
          <Stat label="Dead-lettered" value={stats.data.deliveries.dead} tone={stats.data.deliveries.dead ? 'bad' : undefined} />
          <Stat label="Queue: delayed" value={stats.data.queue.delayed ?? 0} />
          <Stat label="Queue: waiting" value={(stats.data.queue.waiting ?? 0) + (stats.data.queue.prioritized ?? 0)} />
          <Stat label="Queue: active" value={stats.data.queue.active ?? 0} />
        </section>
      )}

      <main>
        {unauthorized ? (
          <div className="empty">Enter the API key (HOOKRELAY_API_KEY, <code>dev-api-key</code> in docker-compose) above.</div>
        ) : route.view === 'endpoints' ? (
          <Endpoints key={key} />
        ) : route.view === 'deliveries' ? (
          <Deliveries key={`${key}${route.status}${route.endpointId}`} status={route.status} endpointId={route.endpointId} />
        ) : route.view === 'dlq' ? (
          <DeadLetters key={key} />
        ) : (
          <Delivery key={`${key}${route.id}`} id={route.id} />
        )}
      </main>
    </div>
  );
}

function Stat({ label, value, tone }: { label: string; value: number; tone?: 'bad' }) {
  return (
    <div className={`stat ${tone ?? ''}`}>
      <div className="stat-value">{value.toLocaleString()}</div>
      <div className="stat-label">{label}</div>
    </div>
  );
}

// ---------------- endpoints ----------------

function Endpoints() {
  const { data, error, refresh } = usePoll(() => api<{ data: Endpoint[] }>('/v1/endpoints'), []);
  const [form, setForm] = useState({ url: '', event_types: '*', max_attempts: 8, rate_limit_per_sec: 50 });
  const [created, setCreated] = useState<{ url: string; secret: string }>();
  const [formError, setFormError] = useState<string>();

  const create = async (e: React.FormEvent) => {
    e.preventDefault();
    setFormError(undefined);
    try {
      const ep = await api<{ url: string; secret: string }>('/v1/endpoints', {
        method: 'POST',
        body: { ...form, event_types: form.event_types.split(',').map((s) => s.trim()).filter(Boolean) },
      });
      setCreated(ep);
      setForm({ ...form, url: '' });
      void refresh();
    } catch (err) {
      setFormError((err as Error).message);
    }
  };

  const toggle = async (ep: Endpoint) => {
    await api(`/v1/endpoints/${ep.id}`, { method: 'PATCH', body: { enabled: !ep.enabled } });
    void refresh();
  };

  return (
    <>
      <form className="card create" onSubmit={create}>
        <h3>Register an endpoint</h3>
        <div className="row">
          <input required type="url" placeholder="https://example.com/webhooks" value={form.url} onChange={(e) => setForm({ ...form, url: e.target.value })} />
          <input title="Subscriptions: event types, prefixes like payment.*, or *" value={form.event_types} onChange={(e) => setForm({ ...form, event_types: e.target.value })} />
          <label>
            attempts <input type="number" min={1} max={50} value={form.max_attempts} onChange={(e) => setForm({ ...form, max_attempts: Number(e.target.value) })} />
          </label>
          <label>
            req/s <input type="number" min={1} value={form.rate_limit_per_sec} onChange={(e) => setForm({ ...form, rate_limit_per_sec: Number(e.target.value) })} />
          </label>
          <button type="submit">Add</button>
        </div>
        {formError && <div className="error">{formError}</div>}
        {created && (
          <div className="secret">
            Signing secret for {created.url}: <code>{created.secret}</code>
          </div>
        )}
      </form>

      {error && <div className="error">{error.message}</div>}
      <table>
        <thead>
          <tr>
            <th>Endpoint</th>
            <th>Subscriptions</th>
            <th>Circuit</th>
            <th className="num">In flight</th>
            <th className="num">Succeeded</th>
            <th className="num">Dead</th>
            <th className="num">Limit</th>
            <th>Last activity</th>
            <th />
          </tr>
        </thead>
        <tbody>
          {data?.data.map((ep) => (
            <tr key={ep.id} className={ep.enabled ? '' : 'disabled'}>
              <td>
                <a href={`#/deliveries?endpoint=${ep.id}`} className="mono">{ep.url}</a>
                {ep.description && <div className="muted">{ep.description}</div>}
              </td>
              <td className="mono small">{ep.event_types.join(', ')}</td>
              <td>
                <Badge kind={ep.circuit?.state ?? 'closed'}>{(ep.circuit?.state ?? 'closed').replace('_', '-')}</Badge>
                {ep.circuit && ep.circuit.windowFailures > 0 && ep.circuit.state === 'closed' && (
                  <span className="muted small"> {ep.circuit.windowFailures}/{ep.circuit.windowRequests} failed</span>
                )}
              </td>
              <td className="num">{ep.pending}</td>
              <td className="num">{ep.succeeded}</td>
              <td className="num">{ep.dead > 0 ? <a href="#/dlq">{ep.dead}</a> : 0}</td>
              <td className="num small">{ep.rate_limit_per_sec}/s · {ep.max_attempts}×</td>
              <td className="small">{ago(ep.last_attempt_at)}</td>
              <td>
                <button className="ghost" onClick={() => toggle(ep)}>{ep.enabled ? 'Disable' : 'Enable'}</button>
              </td>
            </tr>
          ))}
        </tbody>
      </table>
      {data?.data.length === 0 && <div className="empty">No endpoints yet. Register one above, then POST /v1/events.</div>}
    </>
  );
}

// ---------------- deliveries ----------------

function DeliveryTable({ rows, selectable, selected, onSelect }: { rows: DeliverySummary[]; selectable?: boolean; selected?: Set<string>; onSelect?: (id: string) => void }) {
  return (
    <table>
      <thead>
        <tr>
          {selectable && <th />}
          <th>Status</th>
          <th>Event</th>
          <th>Endpoint</th>
          <th className="num">Attempts</th>
          <th>Last error</th>
          <th>Created</th>
          <th>Next / done</th>
        </tr>
      </thead>
      <tbody>
        {rows.map((d) => (
          <tr key={d.id} className="clickable" onClick={() => go(`#/deliveries/${d.id}`)}>
            {selectable && (
              <td onClick={(e) => e.stopPropagation()}>
                <input type="checkbox" checked={selected?.has(d.id)} onChange={() => onSelect?.(d.id)} />
              </td>
            )}
            <td>
              <Badge kind={d.status}>{d.status}</Badge>
              {d.replay_count > 0 && <span className="muted small"> replayed×{d.replay_count}</span>}
            </td>
            <td className="mono small">{d.event_type}</td>
            <td className="mono small truncate">{d.endpoint_url}</td>
            <td className="num">{d.total_attempts}</td>
            <td className="small truncate">{d.last_error ?? ''}</td>
            <td className="small">{ago(d.created_at)}</td>
            <td className="small">{d.completed_at ? ago(d.completed_at) : ago(d.next_attempt_at)}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

function Deliveries({ status, endpointId }: { status?: Status; endpointId?: string }) {
  const qs = new URLSearchParams({ limit: '100', ...(status ? { status } : {}), ...(endpointId ? { endpoint_id: endpointId } : {}) });
  const { data, error } = usePoll(() => api<{ data: DeliverySummary[] }>(`/v1/deliveries?${qs}`), [qs.toString()]);
  const setStatus = (s?: string) => go(`#/deliveries?${new URLSearchParams({ ...(s ? { status: s } : {}), ...(endpointId ? { endpoint: endpointId } : {}) })}`);
  return (
    <>
      <div className="toolbar">
        {(['', 'pending', 'delivering', 'succeeded', 'dead'] as const).map((s) => (
          <button key={s} className={`ghost ${(status ?? '') === s ? 'on' : ''}`} onClick={() => setStatus(s || undefined)}>
            {s || 'all'}
          </button>
        ))}
        {endpointId && (
          <button className="ghost" onClick={() => go(`#/deliveries${status ? `?status=${status}` : ''}`)}>
            endpoint filter ✕
          </button>
        )}
      </div>
      {error && <div className="error">{error.message}</div>}
      {data && <DeliveryTable rows={data.data} />}
      {data?.data.length === 0 && <div className="empty">No deliveries match.</div>}
    </>
  );
}

function DeadLetters() {
  const { data, error, refresh } = usePoll(() => api<{ data: DeliverySummary[] }>('/v1/deliveries?status=dead&limit=500'), []);
  const [selected, setSelected] = useState(new Set<string>());
  const [msg, setMsg] = useState<string>();
  const toggle = (id: string) =>
    setSelected((s) => {
      const n = new Set(s);
      if (n.has(id)) n.delete(id);
      else n.add(id);
      return n;
    });
  const replay = async (ids?: string[]) => {
    const res = await api<{ replayed: number }>('/v1/deliveries/replay', { method: 'POST', body: ids ? { ids, status: 'dead' } : { status: 'dead', limit: 10_000 } });
    setMsg(`Replayed ${res.replayed} deliveries.`);
    setSelected(new Set());
    void refresh();
  };
  return (
    <>
      <div className="toolbar">
        <span className="muted">Deliveries that exhausted their attempts. Fix the receiver, then replay. Receivers see the same delivery id again.</span>
        <span className="spacer" />
        <button disabled={selected.size === 0} onClick={() => replay([...selected])}>Replay selected ({selected.size})</button>
        <button disabled={!data?.data.length} onClick={() => confirm('Replay every dead-lettered delivery?') && replay()}>Replay all</button>
      </div>
      {msg && <div className="ok">{msg}</div>}
      {error && <div className="error">{error.message}</div>}
      {data && <DeliveryTable rows={data.data} selectable selected={selected} onSelect={toggle} />}
      {data?.data.length === 0 && <div className="empty">The dead-letter queue is empty.</div>}
    </>
  );
}

// ---------------- delivery detail ----------------

function Timeline({ attempts, maxAttempts }: { attempts: Attempt[]; maxAttempts: number }) {
  if (attempts.length === 0) return <div className="empty">No attempts yet.</div>;
  return (
    <ol className="timeline">
      {attempts.map((a, i) => {
        const prev = attempts[i - 1];
        const replayStart = prev && prev.round !== a.round;
        return (
          <li key={a.attempt_no} className={`t-${a.outcome}`}>
            {replayStart && <div className="replay-marker">↻ replay #{a.round}</div>}
            <div className="t-dot" />
            <div className="t-body">
              <div className="t-head">
                <strong>Attempt {a.attempt_no}</strong>
                <Badge kind={a.outcome === 'success' ? 'succeeded' : 'dead'}>{a.status_code ?? a.outcome.replace('_', ' ')}</Badge>
                <span className="muted small">
                  {new Date(a.started_at).toLocaleTimeString()} · {a.duration_ms}ms{a.round > 0 ? ` · round ${a.round}` : ''}
                </span>
              </div>
              {a.error && <div className="small">{a.error}</div>}
              {a.response_snippet && <pre className="snippet">{a.response_snippet}</pre>}
              {a.next_retry_at && (
                <div className="muted small">
                  next retry {new Date(a.next_retry_at).toLocaleTimeString()} (+{fmtDur(new Date(a.next_retry_at).getTime() - new Date(a.started_at).getTime())})
                </div>
              )}
              {!a.next_retry_at && a.outcome !== 'success' && i === attempts.length - 1 && <div className="muted small">max attempts ({maxAttempts}) reached → dead-letter queue</div>}
            </div>
          </li>
        );
      })}
    </ol>
  );
}

function Delivery({ id }: { id: string }) {
  const { data, error, refresh } = usePoll(() => api<DeliveryDetail>(`/v1/deliveries/${id}`), [id], 1500);
  const [msg, setMsg] = useState<string>();
  const replay = async () => {
    try {
      await api(`/v1/deliveries/${id}/replay`, { method: 'POST' });
      setMsg('Replay queued.');
      void refresh();
    } catch (err) {
      setMsg((err as Error).message);
    }
  };
  if (error) return <div className="error">{error.message}</div>;
  if (!data) return <div className="empty">Loading…</div>;
  const replayable = data.status === 'succeeded' || data.status === 'dead';
  return (
    <div className="detail">
      <div className="card">
        <div className="detail-head">
          <div>
            <a href="#/deliveries" className="small">← deliveries</a>
            <h2 className="mono">{data.id}</h2>
            <div>
              <Badge kind={data.status}>{data.status}</Badge> <span className="mono small">{data.event.type}</span> → <span className="mono small">{data.endpoint.url}</span>
            </div>
          </div>
          <button disabled={!replayable} title={replayable ? '' : 'Only succeeded or dead deliveries can be replayed'} onClick={replay}>
            ↻ Replay
          </button>
        </div>
        {msg && <div className="ok">{msg}</div>}
        <dl className="facts">
          <dt>Attempts (this round / total)</dt>
          <dd>
            {data.attempt_count} / {data.total_attempts} of max {data.endpoint.max_attempts}
          </dd>
          <dt>Replays</dt>
          <dd>{data.replay_count}</dd>
          <dt>Created</dt>
          <dd>{new Date(data.created_at).toLocaleString()}</dd>
          <dt>{data.completed_at ? 'Completed' : 'Next attempt'}</dt>
          <dd>{new Date(data.completed_at ?? data.next_attempt_at).toLocaleString()}</dd>
        </dl>
      </div>
      <div className="cols">
        <div className="card">
          <h3>Attempts</h3>
          <Timeline attempts={data.attempts} maxAttempts={data.endpoint.max_attempts} />
        </div>
        <div className="card">
          <h3>Payload</h3>
          <pre className="payload">{JSON.stringify({ id: data.event.id, type: data.event.type, created_at: data.event.created_at, data: data.event.payload }, null, 2)}</pre>
        </div>
      </div>
    </div>
  );
}
