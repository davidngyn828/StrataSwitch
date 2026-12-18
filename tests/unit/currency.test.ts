import { describe, expect, it } from 'vitest';
import { minorUnitsToDecimalString } from '../../src/canonical/index.js';

describe('minorUnitsToDecimalString', () => {
  it.each([
    [12_500, 'EUR', '125.00'],
    [5, 'EUR', '0.05'],
    [0, 'EUR', '0.00'],
    [1_500, 'JPY', '1500'],
    [1_234_567, 'USDC', '1.234567'],
    [42, 'USDC', '0.000042'],
  ])('%i %s → %s', (amount, currency, expected) => {
    expect(minorUnitsToDecimalString(amount, currency)).toBe(expected);
  });

  it('rejects unknown currencies and non-integers', () => {
    expect(() => minorUnitsToDecimalString(1, 'XYZ')).toThrow();
    expect(() => minorUnitsToDecimalString(1.5, 'EUR')).toThrow();
  });
});
