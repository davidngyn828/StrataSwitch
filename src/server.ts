import { loadEnv } from './config/env.js';
import { createDb } from './db/client.js';
import { buildApp } from './api/app.js';

const env = loadEnv();
const { pool } = createDb(env.DATABASE_URL);

const app = buildApp({
  env,
  readiness: { postgres: () => pool.query('select 1') },
});

const shutdown = async (signal: string) => {
  app.log.info({ signal }, 'shutting down');
  await app.close();
  await pool.end();
  process.exit(0);
};
process.on('SIGINT', () => void shutdown('SIGINT'));
process.on('SIGTERM', () => void shutdown('SIGTERM'));

await app.listen({ port: env.PORT, host: env.HOST });
