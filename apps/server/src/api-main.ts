import { buildApi } from './api.js';
import { loadConfig } from './config.js';
import { createContext } from './context.js';
import { createMetrics } from './metrics.js';

const cfg = loadConfig();
const ctx = await createContext(cfg, { name: 'hookrelay-api', migrate: true });
const metrics = createMetrics('api');
const app = await buildApi(ctx, metrics);
await app.listen({ port: cfg.PORT, host: cfg.HOST });

const shutdown = async (signal: string) => {
  ctx.log.info({ signal }, 'shutting down');
  await app.close();
  await ctx.close();
  process.exit(0);
};
process.on('SIGTERM', () => void shutdown('SIGTERM'));
process.on('SIGINT', () => void shutdown('SIGINT'));
