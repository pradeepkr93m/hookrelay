CREATE TABLE endpoints (
  id                 uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  url                text        NOT NULL,
  description        text        NOT NULL DEFAULT '',
  secret             text        NOT NULL,
  -- Event types this endpoint subscribes to. '*' matches everything; 'payment.*' matches a prefix.
  event_types        text[]      NOT NULL DEFAULT ARRAY['*'],
  enabled            boolean     NOT NULL DEFAULT true,
  max_attempts       integer     NOT NULL CHECK (max_attempts BETWEEN 1 AND 50),
  rate_limit_per_sec integer     NOT NULL CHECK (rate_limit_per_sec BETWEEN 1 AND 10000),
  created_at         timestamptz NOT NULL DEFAULT now(),
  updated_at         timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE events (
  id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  type            text        NOT NULL,
  payload         jsonb       NOT NULL,
  idempotency_key text        UNIQUE,
  created_at      timestamptz NOT NULL DEFAULT now()
);

-- One row per (event, endpoint). This table, not Redis, is the source of truth for delivery state.
CREATE TABLE deliveries (
  id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  event_id        uuid        NOT NULL REFERENCES events(id) ON DELETE CASCADE,
  endpoint_id     uuid        NOT NULL REFERENCES endpoints(id) ON DELETE CASCADE,
  -- pending:    waiting for next_attempt_at
  -- delivering: a worker holds a lease until lease_until
  -- succeeded:  receiver returned 2xx
  -- dead:       max attempts exhausted (the dead-letter queue); replayable
  status          text        NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','delivering','succeeded','dead')),
  attempt_count   integer     NOT NULL DEFAULT 0, -- attempts in the current round (reset by replay)
  total_attempts  integer     NOT NULL DEFAULT 0, -- attempts across all rounds
  replay_count    integer     NOT NULL DEFAULT 0,
  next_attempt_at timestamptz NOT NULL DEFAULT now(),
  lease_until     timestamptz,
  last_error      text,
  last_status_code integer,
  created_at      timestamptz NOT NULL DEFAULT now(),
  updated_at      timestamptz NOT NULL DEFAULT now(),
  completed_at    timestamptz,
  UNIQUE (event_id, endpoint_id)
);
CREATE INDEX deliveries_endpoint_created ON deliveries (endpoint_id, created_at DESC);
CREATE INDEX deliveries_status_created ON deliveries (status, created_at DESC);
-- Reconciler scan: only rows that still need work.
CREATE INDEX deliveries_open ON deliveries (next_attempt_at) WHERE status IN ('pending','delivering');

CREATE TABLE delivery_attempts (
  id               bigserial PRIMARY KEY,
  delivery_id      uuid        NOT NULL REFERENCES deliveries(id) ON DELETE CASCADE,
  attempt_no       integer     NOT NULL, -- 1-based, across all rounds
  round            integer     NOT NULL, -- 0 = original, n = n-th replay
  started_at       timestamptz NOT NULL,
  duration_ms      integer     NOT NULL,
  outcome          text        NOT NULL CHECK (outcome IN ('success','http_error','timeout','network_error')),
  status_code      integer,
  error            text,
  response_snippet text,
  next_retry_at    timestamptz
);
CREATE INDEX delivery_attempts_delivery ON delivery_attempts (delivery_id, attempt_no);
