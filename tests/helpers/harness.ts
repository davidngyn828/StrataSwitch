import { randomUUID } from 'node:crypto';
import { createServer, type Server } from 'node:http';
import { createServer as createTcpServer } from 'node:net';
import type { AddressInfo } from 'node:net';
import type { IdentityVerification, PaymentTransfer } from '../../src/canonical/index.js';
import { buildMockVendorServer, type MockVendorServer } from '../../src/sandbox/mock-vendors.server.js';
import type { RawWebhook } from '../../src/adapters/index.js';

export interface Sandbox extends MockVendorServer {
  baseUrl: string;
  close(): Promise<void>;
}

export async function startSandbox(): Promise<Sandbox> {
  const s = buildMockVendorServer();
  await s.app.listen({ port: 0, host: '127.0.0.1' });
  const { port } = s.app.server.address() as AddressInfo;
  return { ...s, baseUrl: `http://127.0.0.1:${port}`, close: () => s.app.close() };
}

/** Local HTTP endpoint that records every webhook the sandbox pushes. */
export interface WebhookSink {
  url: string;
  received: RawWebhook[];
  close(): Promise<void>;
}

export async function startWebhookSink(): Promise<WebhookSink> {
  const received: RawWebhook[] = [];
  const server: Server = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on('data', (c: Buffer) => chunks.push(c));
    req.on('end', () => {
      const headers: Record<string, string> = {};
      for (const [k, v] of Object.entries(req.headers)) if (typeof v === 'string') headers[k] = v;
      received.push({ body: Buffer.concat(chunks).toString('utf8'), headers });
      res.writeHead(200).end();
    });
  });
  await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
  const { port } = server.address() as AddressInfo;
  return { url: `http://127.0.0.1:${port}/hook`, received, close: () => new Promise((r) => server.close(() => r())) };
}

const now = () => new Date().toISOString();

export function baselineVerification(providerId: string, providerReference: string, userId = 'user-1'): IdentityVerification {
  return {
    verification_id: randomUUID(),
    external_user_id: userId,
    subject_type: 'INDIVIDUAL',
    status: 'PENDING',
    provider_id: providerId,
    provider_reference: providerReference,
    documents: [],
    rejection_reasons: [],
    required_actions: [],
    created_at: now(),
    updated_at: now(),
  };
}

export function baselineTransfer(overrides: Partial<PaymentTransfer> = {}): PaymentTransfer {
  return {
    transfer_id: randomUUID(),
    idempotency_key: 'idem-base-0001',
    rail: 'SEPA_INST',
    amount_minor_units: 12_500,
    currency: 'EUR',
    source_account: { type: 'IBAN', iban: 'DE89370400440532013000', holder_name: 'Acme GmbH' },
    destination_account: { type: 'IBAN', iban: 'FR1420041010050500013M02606', holder_name: 'Ada Lovelace' },
    status: 'QUEUED',
    created_at: now(),
    updated_at: now(),
    ...overrides,
  };
}

/** A localhost URL nobody is listening on (port 1 is blocked by fetch itself, so find a real free one). */
export async function closedPortUrl(): Promise<string> {
  const srv = createTcpServer();
  await new Promise<void>((r) => srv.listen(0, '127.0.0.1', r));
  const { port } = srv.address() as AddressInfo;
  await new Promise<void>((r) => srv.close(() => r()));
  return `http://127.0.0.1:${port}`;
}
