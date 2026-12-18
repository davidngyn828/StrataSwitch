import { drizzle } from 'drizzle-orm/node-postgres';
import pg from 'pg';
import * as schema from './schema.js';

export type Database = ReturnType<typeof createDb>['db'];

export function createDb(connectionString: string) {
  const pool = new pg.Pool({ connectionString, max: 20 });
  const db = drizzle(pool, { schema });
  return { db, pool };
}
