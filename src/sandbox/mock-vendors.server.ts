import Fastify, { type FastifyInstance } from 'fastify';
import { pathToFileURL } from 'node:url';
import { z } from 'zod';
import { ChaosController, DEFAULT_CHAOS } from './chaos.js';
import { createSandboxSecrets, type SandboxSecrets } from './secrets.js';
import { createCryptoMock } from './vendors/crypto.mock.js';
import { createOnfidoMock } from './vendors/onfido.mock.js';
import { createSepaMock } from './vendors/sepa.mock.js';
import { createSumsubMock } from './vendors/sumsub.mock.js';
import type { MockVendor } from './vendors/types.js';

const ChaosPatchSchema = z
  .object({
    latencyMs: z.number().int().min(0).max(60_000),
    down: z.boolean(),
    failNext: z.number().int().min(0),
    failStatus: z.number().int().min(400).max(599),
    errorRate: z.number().min(0).max(1),
    rateLimitPerSec: z.number().int().min(1).nullable(),
    failAfterCommit: z.number().int().min(0),
    extraWebhookCopies: z.number().int().min(0).max(50),
  })
  .partial()
  .strict();

const EmitSchema = z.object({
  callback_url: z.string().url(),
  reference: z.string().min(1),
  state: z.record(z.string(), z.unknown()).optional(),
  event_id: z.string().optional(),
  occurred_at: z.string().datetime({ offset: true }).optional(),
  copies: z.number().int().min(1).max(50).default(1),
});

export interface MockVendorServer {
  app: FastifyInstance;
  chaos: ChaosController;
  secrets: SandboxSecrets;
  vendors: Record<string, MockVendor>;
}

export interface MockVendorServerOptions {
  chaos?: ChaosController;
  secrets?: Partial<SandboxSecrets>;
  logger?: boolean;
}

/**
 * Five fake vendors (Sumsub-like, Onfido-like, two SEPA Instant rails, USDC/Solana rail) behind one
 * Fastify app, with per-vendor chaos controls:
 *
 *   PUT    /__chaos/:vendor            partial ChaosConfig (latency, down, failNext, errorRate,
 *                                      rateLimitPerSec, failAfterCommit, extraWebhookCopies)
 *   DELETE /__chaos[/:vendor]          reset chaos + counters
 *   GET    /__chaos/:vendor            config + stats
 *   POST   /__sandbox/:vendor/webhooks mutate a resource's vendor-native state and push a signed
 *                                      webhook to callback_url (duplicates via `copies`)
 */
export function buildMockVendorServer(opts: MockVendorServerOptions = {}): MockVendorServer {
  const app = Fastify({ logger: opts.logger ?? false, forceCloseConnections: true });
  const chaos = opts.chaos ?? new ChaosController();
  const secrets = createSandboxSecrets(opts.secrets);

  const list: MockVendor[] = [
    createSumsubMock(secrets.sumsubWebhookSecret),
    createOnfidoMock(secrets.onfidoWebhookSecret),
    createSepaMock(secrets.sepaWebhookSecret),
    createSepaMock(secrets.sepaWebhookSecret, 'sepa-rail-b'), // second SEPA vendor so failover can be exercised
    createCryptoMock(secrets.cryptoPrivateKey),
  ];
  const vendors = Object.fromEntries(list.map((v) => [v.id, v]));

  const vendorOf = (url: string): string | undefined => {
    const seg = url.split('?')[0]!.split('/')[1];
    return seg && seg in vendors ? seg : undefined;
  };

  app.addHook('onRequest', async (req, reply) => {
    const vendor = vendorOf(req.url);
    if (!vendor) return;
    const failure = await chaos.beforeHandle(vendor);
    if (failure) {
      for (const [k, v] of Object.entries(failure.headers ?? {})) reply.header(k, v);
      return reply.code(failure.status).send(failure.body);
    }
  });

  // Post-commit failure: the handler already mutated vendor state; the caller just sees a 500.
  app.addHook('onSend', async (req, reply, payload) => {
    const vendor = vendorOf(req.url);
    if (vendor && req.method === 'POST' && reply.statusCode < 300 && chaos.consumeFailAfterCommit(vendor)) {
      reply.code(500).header('content-type', 'application/json');
      return JSON.stringify({ error: 'internal_error', chaos: 'fail_after_commit' });
    }
    return payload;
  });

  for (const v of list) v.register(app);

  app.get('/__chaos', async () => Object.fromEntries(Object.keys(vendors).map((id) => [id, { config: chaos.get(id), stats: chaos.stats(id) }])));
  app.get<{ Params: { vendor: string } }>('/__chaos/:vendor', async (req, reply) =>
    req.params.vendor in vendors ? { config: chaos.get(req.params.vendor), stats: chaos.stats(req.params.vendor), created: vendors[req.params.vendor]!.createdCount() } : reply.code(404).send({ error: 'unknown vendor' }),
  );
  app.put<{ Params: { vendor: string } }>('/__chaos/:vendor', async (req, reply) => {
    if (!(req.params.vendor in vendors)) return reply.code(404).send({ error: 'unknown vendor' });
    const patch = ChaosPatchSchema.safeParse(req.body);
    if (!patch.success) return reply.code(400).send({ error: patch.error.flatten() });
    return chaos.configure(req.params.vendor, patch.data);
  });
  app.delete<{ Params: { vendor?: string } }>('/__chaos/:vendor?', async (req, reply) => {
    const v = req.params.vendor;
    if (v && !(v in vendors)) return reply.code(404).send({ error: 'unknown vendor' });
    chaos.reset(v);
    for (const vendor of v ? [vendors[v]!] : list) vendor.reset();
    return { reset: v ?? 'all', defaults: DEFAULT_CHAOS };
  });

  app.post<{ Params: { vendor: string } }>('/__sandbox/:vendor/webhooks', async (req, reply) => {
    const vendor = vendors[req.params.vendor];
    if (!vendor) return reply.code(404).send({ error: 'unknown vendor' });
    const body = EmitSchema.safeParse(req.body);
    if (!body.success) return reply.code(400).send({ error: body.error.flatten() });
    const b = body.data;
    try {
      const statuses = await vendor.emitWebhook({
        callbackUrl: b.callback_url,
        reference: b.reference,
        state: b.state,
        eventId: b.event_id,
        occurredAt: b.occurred_at,
        copies: b.copies + chaos.get(vendor.id).extraWebhookCopies,
      });
      return { delivered: statuses.length, statuses };
    } catch (err) {
      return reply.code(404).send({ error: (err as Error).message });
    }
  });

  return { app, chaos, secrets, vendors };
}

// `npm run sandbox` → standalone server on :4010
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const port = Number(process.env.SANDBOX_PORT ?? 4010);
  const { app, secrets } = buildMockVendorServer({ logger: true });
  await app.listen({ port, host: '127.0.0.1' });
  app.log.info({ cryptoWebhookPublicKey: secrets.cryptoPublicKey.export({ type: 'spki', format: 'pem' }) }, 'sandbox vendors ready');
}
