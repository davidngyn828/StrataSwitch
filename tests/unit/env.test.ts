import { describe, expect, it } from 'vitest';
import { loadEnv } from '../../src/config/env.js';

const good = {
  DATABASE_URL: 'postgres://u:p@localhost:5432/db',
  REDIS_URL: 'redis://localhost:6379',
  KAFKA_BROKERS: 'a:9092, b:9092',
};

describe('loadEnv', () => {
  it('parses brokers and applies defaults', () => {
    const env = loadEnv(good);
    expect(env.KAFKA_BROKERS).toEqual(['a:9092', 'b:9092']);
    expect(env.PORT).toBe(3000);
  });

  it('lists every invalid variable', () => {
    expect(() => loadEnv({})).toThrow(/DATABASE_URL[\s\S]*REDIS_URL[\s\S]*KAFKA_BROKERS/);
  });
});
