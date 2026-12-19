import type { FastifyInstance } from 'fastify';
import type { WebhookGateway } from '../engine/webhook-gateway.js';

/**
 * Public vendor-facing endpoint. Registered in its own encapsulated plugin so the raw-body parser
 * applies here only: signatures are computed over the exact bytes, never over re-serialised JSON.
 */
export function webhookRoutes(gateway: WebhookGateway) {
  return async (app: FastifyInstance) => {
    app.addContentTypeParser('*', { parseAs: 'string', bodyLimit: 1_048_576 }, (_req, body, done) => done(null, body));
    // Vendors occasionally POST with no body/content-type; treat as empty so it fails signature check (401), not 415.
    app.addContentTypeParser('application/json', { parseAs: 'string', bodyLimit: 1_048_576 }, (_req, body, done) => done(null, body));

    app.post<{ Params: { provider: string }; Body: string }>('/webhooks/inbound/:provider', async (req, reply) => {
      const res = await gateway.ingest(req.params.provider, typeof req.body === 'string' ? req.body : '', req.headers);
      return reply.code(res.status).send(res.body);
    });
  };
}
