import { sql } from 'drizzle-orm';
import { loadEnv } from '../config/env.js';
import { createDb } from './client.js';
import { routingPolicies, type NewRoutingPolicy } from './schema.js';

const EU = ['AT', 'BE', 'DE', 'ES', 'FR', 'GB', 'IE', 'IT', 'NL', 'PT'];

/** Starter routing: EU KYC → Sumsub (Onfido fallback), US → Onfido; SEPA A → B; USDC → crypto rail. */
export const DEFAULT_POLICIES: NewRoutingPolicy[] = [
  { name: 'eu-kyc', domain: 'KYC', priority: 10, conditions: { country: EU }, targets: [{ provider: 'sumsub', weight: 100 }], fallbackChain: ['onfido'] },
  { name: 'us-kyc', domain: 'KYC', priority: 20, conditions: { country: ['US'] }, targets: [{ provider: 'onfido', weight: 100 }], fallbackChain: [] },
  { name: 'sepa-instant', domain: 'PAYMENT', priority: 10, conditions: { rail: ['SEPA_INST'] }, targets: [{ provider: 'sepa-rail-a', weight: 100 }], fallbackChain: ['sepa-rail-b'] },
  { name: 'usdc-solana', domain: 'PAYMENT', priority: 20, conditions: { rail: ['USDC_SOL'] }, targets: [{ provider: 'crypto-usdc', weight: 100 }], fallbackChain: [] },
];

const env = loadEnv();
const { db, pool } = createDb(env.DATABASE_URL);
// Insert-only: never overwrite policies an operator has edited at runtime.
await db.insert(routingPolicies).values(DEFAULT_POLICIES).onConflictDoNothing({ target: [routingPolicies.domain, routingPolicies.name] });
console.log(`seeded routing policies (${(await db.select({ n: sql<number>`count(*)` }).from(routingPolicies))[0]?.n} total)`);
await pool.end();
