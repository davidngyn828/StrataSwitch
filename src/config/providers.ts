import { CryptoUsdcAdapter, OnfidoAdapter, ProviderRegistry, SepaRailAAdapter, SumsubAdapter } from '../adapters/index.js';

/**
 * Build the adapter registry from environment. Every `*_BASE_URL` defaults to the local chaos
 * sandbox (`npm run sandbox`), so a fresh checkout runs end to end; point them at real vendors and
 * supply real secrets for anything else.
 */
export function buildRegistry(env: NodeJS.ProcessEnv = process.env): ProviderRegistry {
  const sandbox = env.SANDBOX_BASE_URL ?? 'http://127.0.0.1:4010';
  const url = (name: string) => env[name] ?? sandbox;
  const timeoutMs = Number(env.VENDOR_TIMEOUT_MS ?? 5_000);
  const sepa = (id: string, prefix: string) =>
    new SepaRailAAdapter({ id, baseUrl: url(`${prefix}_BASE_URL`), apiKey: env[`${prefix}_API_KEY`] ?? 'sandbox', webhookSecret: env[`${prefix}_WEBHOOK_SECRET`] ?? 'sandbox-sepa-secret', timeoutMs });

  return new ProviderRegistry()
    .register(new SumsubAdapter({ baseUrl: url('SUMSUB_BASE_URL'), appToken: env.SUMSUB_APP_TOKEN ?? 'sandbox', webhookSecret: env.SUMSUB_WEBHOOK_SECRET ?? 'sandbox-sumsub-secret', timeoutMs }))
    .register(new OnfidoAdapter({ baseUrl: url('ONFIDO_BASE_URL'), apiToken: env.ONFIDO_API_TOKEN ?? 'sandbox', webhookSecret: env.ONFIDO_WEBHOOK_SECRET ?? 'sandbox-onfido-secret', timeoutMs }))
    .register(sepa('sepa-rail-a', 'SEPA_RAIL_A'))
    .register(sepa('sepa-rail-b', 'SEPA_RAIL_B'))
    // Outbound calls don't verify webhooks; the Milestone 5 gateway needs the real PEM public key.
    .register(new CryptoUsdcAdapter({ baseUrl: url('CRYPTO_USDC_BASE_URL'), apiKey: env.CRYPTO_USDC_API_KEY ?? 'sandbox', webhookPublicKey: env.CRYPTO_USDC_WEBHOOK_PUBLIC_KEY ?? '', timeoutMs }));
}
