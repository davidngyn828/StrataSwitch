import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { startSandbox, type Sandbox } from '../helpers/harness.js';

let sb: Sandbox;
beforeAll(async () => void (sb = await startSandbox()));
afterAll(() => sb.close());

const api = (path: string, init?: RequestInit) =>
  fetch(`${sb.baseUrl}${path}`, { ...init, headers: init?.body ? { 'content-type': 'application/json' } : {} });

describe('sandbox admin API', () => {
  it('configures chaos over HTTP and reports stats', async () => {
    const put = await api('/__chaos/sumsub', { method: 'PUT', body: JSON.stringify({ failNext: 1, failStatus: 503 }) });
    expect(put.status).toBe(200);
    expect((await api('/sumsub/resources/applicants', { method: 'POST', body: JSON.stringify({ externalUserId: 'x' }) })).status).toBe(503);
    expect((await api('/sumsub/resources/applicants', { method: 'POST', body: JSON.stringify({ externalUserId: 'x' }) })).status).toBe(201);
    const state = (await (await api('/__chaos/sumsub')).json()) as { stats: unknown; created: number };
    expect(state.stats).toEqual({ received: 2, chaosFailures: 1 });
    expect(state.created).toBe(1);
  });

  it('rejects unknown fields, unknown vendors, and resets', async () => {
    expect((await api('/__chaos/sumsub', { method: 'PUT', body: JSON.stringify({ bogus: 1 }) })).status).toBe(400);
    expect((await api('/__chaos/nope', { method: 'PUT', body: '{}' })).status).toBe(404);
    expect((await api('/__chaos', { method: 'DELETE' })).status).toBe(200);
    expect(((await (await api('/__chaos/sumsub')).json()) as { stats: { received: number } }).stats.received).toBe(0);
  });

  it('404s webhook emission for unknown resources', async () => {
    const res = await api('/__sandbox/sumsub/webhooks', { method: 'POST', body: JSON.stringify({ callback_url: 'http://127.0.0.1:1/x', reference: 'missing' }) });
    expect(res.status).toBe(404);
  });
});
