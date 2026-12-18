import { generateKeyPairSync, type KeyObject } from 'node:crypto';

export interface SandboxSecrets {
  sumsubWebhookSecret: string;
  onfidoWebhookSecret: string;
  sepaWebhookSecret: string;
  cryptoPrivateKey: KeyObject;
  cryptoPublicKey: KeyObject;
}

/** Dev-only credentials for the mock vendors. Ed25519 keypair is fresh per process. */
export function createSandboxSecrets(overrides: Partial<SandboxSecrets> = {}): SandboxSecrets {
  const { privateKey, publicKey } = generateKeyPairSync('ed25519');
  return {
    sumsubWebhookSecret: 'sandbox-sumsub-secret',
    onfidoWebhookSecret: 'sandbox-onfido-secret',
    sepaWebhookSecret: 'sandbox-sepa-secret',
    cryptoPrivateKey: privateKey,
    cryptoPublicKey: publicKey,
    ...overrides,
  };
}
