import client from 'prom-client';

export function createMetrics(service: 'api' | 'worker') {
  const registry = new client.Registry();
  registry.setDefaultLabels({ service });
  client.collectDefaultMetrics({ register: registry, prefix: 'hookrelay_' });

  return {
    registry,
    eventsIngested: new client.Counter({
      name: 'hookrelay_events_ingested_total',
      help: 'Events accepted by the API',
      labelNames: ['duplicate'] as const,
      registers: [registry],
    }),
    deliveriesCreated: new client.Counter({
      name: 'hookrelay_deliveries_created_total',
      help: 'Deliveries fanned out from events (one per matching endpoint)',
      registers: [registry],
    }),
    attempts: new client.Counter({
      name: 'hookrelay_delivery_attempts_total',
      help: 'HTTP delivery attempts by outcome',
      labelNames: ['outcome'] as const,
      registers: [registry],
    }),
    attemptDuration: new client.Histogram({
      name: 'hookrelay_delivery_attempt_duration_seconds',
      help: 'Duration of HTTP delivery attempts',
      labelNames: ['outcome'] as const,
      buckets: [0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10],
      registers: [registry],
    }),
    endToEnd: new client.Histogram({
      name: 'hookrelay_delivery_end_to_end_seconds',
      help: 'Event ingestion to successful delivery, including retries',
      buckets: [0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300, 1800, 3600],
      registers: [registry],
    }),
    deadLettered: new client.Counter({
      name: 'hookrelay_deliveries_dead_lettered_total',
      help: 'Deliveries moved to the dead-letter queue after max attempts',
      registers: [registry],
    }),
    deferred: new client.Counter({
      name: 'hookrelay_delivery_deferrals_total',
      help: 'Delivery attempts postponed without consuming an attempt',
      labelNames: ['reason'] as const,
      registers: [registry],
    }),
    breakerTransitions: new client.Counter({
      name: 'hookrelay_circuit_breaker_opened_total',
      help: 'Times an endpoint circuit breaker opened',
      registers: [registry],
    }),
    reconciled: new client.Counter({
      name: 'hookrelay_reconciler_reenqueued_total',
      help: 'Deliveries re-enqueued by the reconciler because their queue job was missing or stale',
      registers: [registry],
    }),
    replays: new client.Counter({
      name: 'hookrelay_replays_total',
      help: 'Deliveries replayed manually',
      labelNames: ['mode'] as const,
      registers: [registry],
    }),
  };
}

export type Metrics = ReturnType<typeof createMetrics>;
