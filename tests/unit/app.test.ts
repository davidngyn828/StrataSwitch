import { describe, expect, it } from 'vitest';
import { buildApp } from '../../src/api/app.js';

const env = { LOG_LEVEL: 'silent', NODE_ENV: 'test' } as const;

describe('health endpoints', () => {
  it('/health is always ok', async () => {
    const res = await buildApp({ env }).inject('/health');
    expect(res.statusCode).toBe(200);
  });

  it('/ready is 503 when a dependency is down', async () => {
    const app = buildApp({
      env,
      readiness: { postgres: async () => {}, redis: async () => { throw new Error('boom'); } },
    });
    const res = await app.inject('/ready');
    expect(res.statusCode).toBe(503);
    expect(res.json()).toMatchObject({ checks: { postgres: 'ok', redis: 'down' } });
  });
});
