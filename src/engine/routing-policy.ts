import { createHash } from 'node:crypto';
import { z } from 'zod';
import { ProviderIdSchema, type InitiateVerificationRequest, type PaymentTransferRequest } from '../canonical/index.js';

const Range = z.object({ gt: z.number(), gte: z.number(), lt: z.number(), lte: z.number() }).partial().strict();
const AnyOf = z.array(z.string().min(1)).min(1);

/** Rule predicate. Every key present must match; array values mean "any of". Empty = matches all. */
export const PolicyConditionsSchema = z
  .object({
    country: AnyOf,
    subject_type: AnyOf,
    level: AnyOf,
    rail: AnyOf,
    currency: AnyOf,
    destination_country: AnyOf,
    amount_minor_units: Range,
  })
  .partial()
  .strict();
export type PolicyConditions = z.infer<typeof PolicyConditionsSchema>;

export const PolicyTargetsSchema = z
  .array(z.object({ provider: ProviderIdSchema, weight: z.number().int().min(0).max(100) }))
  .min(1)
  .refine((t) => t.some((x) => x.weight > 0), 'at least one target needs weight > 0')
  .refine((t) => new Set(t.map((x) => x.provider)).size === t.length, 'duplicate target provider');

export const FallbackChainSchema = z.array(ProviderIdSchema);

export interface LoadedPolicy {
  id: string;
  name: string;
  domain: 'KYC' | 'PAYMENT' | 'CARD';
  priority: number;
  version: number;
  conditions: PolicyConditions;
  targets: z.infer<typeof PolicyTargetsSchema>;
  fallbackChain: string[];
}

export type RoutingFacts = Record<string, string | number | undefined>;

export function factsForKyc(req: InitiateVerificationRequest): RoutingFacts {
  return { country: req.applicant.country, subject_type: req.applicant.subject_type, level: req.level };
}

export function factsForPayment(req: PaymentTransferRequest): RoutingFacts {
  const d = req.destination_account;
  return {
    rail: req.rail,
    currency: req.currency,
    amount_minor_units: req.amount_minor_units,
    destination_country: d.type === 'IBAN' ? d.iban.slice(0, 2) : d.type === 'SWIFT' ? d.country : undefined,
  };
}

export function matchesConditions(c: PolicyConditions, facts: RoutingFacts): boolean {
  for (const [key, want] of Object.entries(c)) {
    const got = facts[key];
    if (key === 'amount_minor_units') {
      const r = want as z.infer<typeof Range>;
      if (typeof got !== 'number') return false;
      if (r.gt !== undefined && !(got > r.gt)) return false;
      if (r.gte !== undefined && !(got >= r.gte)) return false;
      if (r.lt !== undefined && !(got < r.lt)) return false;
      if (r.lte !== undefined && !(got <= r.lte)) return false;
    } else if (got === undefined || !(want as string[]).includes(String(got))) {
      return false;
    }
  }
  return true;
}

/** Stable fraction in [0,1) for `(salt, key)`: the same request always lands on the same side of a canary split. */
export function stableFraction(salt: string, key: string): number {
  return createHash('sha256').update(`${salt}:${key}`).digest().readUInt32BE(0) / 2 ** 32;
}

/** Weighted choice by cumulative weight; zero-weight targets are never picked. */
export function pickWeighted(targets: ReadonlyArray<{ provider: string; weight: number }>, fraction: number): string {
  const live = targets.filter((t) => t.weight > 0);
  const total = live.reduce((n, t) => n + t.weight, 0);
  let acc = 0;
  for (const t of live) {
    acc += t.weight;
    if (fraction * total < acc) return t.provider;
  }
  return live[live.length - 1]!.provider;
}
