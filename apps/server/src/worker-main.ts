import { createServer } from 'node:http';
import { loadConfig } from './config.js';
import { createContext } from './context.js';
import { createMetrics } from './metrics.js';
import { startWorker } from './worker.js';

const cfg = loadConfig();
const ctx = await createContext(cfg, { name: 'hookrelay-worker', migrate: true });
const metrics = createMetrics('worker');
const w = startWorker(ctx, metrics);

// Worker metrics on their own port (the API process exports API-side metrics).
const metricsServer = createServer(async (req, res) => {
  if (req.url === '/metrics') {
    res.setHeader('content-type', metrics.registry.contentType);
    res.end(await metrics.registry.metrics());
  } else if (req.url === '/healthz') {
    res.end(w.worker.isRunning() ? 'ok' : 'stopped');
  } else {
    res.statusCode = 404;
    res.end();
  }
});
metricsServer.on('error', (err) => ctx.log.error({ err }, 'worker metrics server failed; continuing without it'));
metricsServer.listen(cfg.WORKER_METRICS_PORT);

ctx.log.info({ concurrency: cfg.WORKER_CONCURRENCY, metricsPort: cfg.WORKER_METRICS_PORT }, 'worker started');

const shutdown = async (signal: string) => {
  ctx.log.info({ signal }, 'draining worker');
  // worker.close() waits for in-flight deliveries to finish; jobs not started stay in Redis.
  await w.close();
  metricsServer.close();
  await ctx.close();
  process.exit(0);
};
process.on('SIGTERM', () => void shutdown('SIGTERM'));
process.on('SIGINT', () => void shutdown('SIGINT'));
