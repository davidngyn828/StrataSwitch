import { z } from 'zod';

export const SCHEMA_VERSION = 1 as const;

export const UuidSchema = z.string().uuid();
export const IsoDateTimeSchema = z.string().datetime({ offset: true });
export const CountryCodeSchema = z.string().regex(/^[A-Z]{2}$/, 'ISO 3166-1 alpha-2, uppercase');

/** Opaque id of a vendor adapter, e.g. "sumsub", "onfido". Lowercase kebab/underscore. */
export const ProviderIdSchema = z.string().regex(/^[a-z][a-z0-9_-]{1,39}$/);

/** Safe integer, minor units (cents). Never floats for money. */
export const MinorUnitsSchema = z.number().int().positive().max(Number.MAX_SAFE_INTEGER);

export const IdempotencyKeySchema = z.string().min(8).max(128).regex(/^[A-Za-z0-9._:-]+$/);

export type ProviderId = z.infer<typeof ProviderIdSchema>;
