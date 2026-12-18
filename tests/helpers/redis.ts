import { spawn, spawnSync, type ChildProcess } from 'node:child_process';
import { existsSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Redis } from 'ioredis';

/** Suites needing real Redis use `describe.skipIf(!redisAvailable)`. */
export const redisAvailable = !!process.env.TEST_REDIS_URL || spawnSync('redis-server', ['--version']).status === 0;

export interface TestRedis {
  /** A redis:// URL, or a unix socket path (ioredis accepts both). */
  url: string;
  stop(): Promise<void>;
}

/**
 * Real Redis (Lua is required). Uses TEST_REDIS_URL if set (e.g. docker compose), otherwise spawns a
 * throwaway local `redis-server` on a private unix socket: no TCP port, so parallel test files can
 * never collide. Returns null when neither is possible → suites skip.
 */
export async function startTestRedis(): Promise<TestRedis | null> {
  if (process.env.TEST_REDIS_URL) return { url: process.env.TEST_REDIS_URL, stop: async () => {} };
  if (!redisAvailable) return null;

  const dir = mkdtempSync(join(tmpdir(), 'strata-redis-'));
  const sock = join(dir, 'redis.sock');
  const child: ChildProcess = spawn('redis-server', ['--port', '0', '--unixsocket', sock, '--unixsocketperm', '700', '--save', '', '--appendonly', 'no'], { stdio: 'ignore' });
  let exited = false;
  child.once('exit', () => (exited = true));

  const cleanup = () => rmSync(dir, { recursive: true, force: true });
  const abort = () => {
    child.kill();
    cleanup();
    return null;
  };

  // The socket file appears once the server is listening.
  const deadline = Date.now() + 5_000;
  while (!existsSync(sock)) {
    if (exited || Date.now() > deadline) return abort();
    await new Promise((r) => setTimeout(r, 20));
  }
  const probe = new Redis(sock, { lazyConnect: true, maxRetriesPerRequest: 1, retryStrategy: () => null });
  probe.on('error', () => {});
  try {
    await probe.connect();
    await probe.ping();
  } catch {
    return abort();
  } finally {
    probe.disconnect();
  }
  return {
    url: sock,
    stop: () =>
      new Promise((resolve) => {
        const done = () => { cleanup(); resolve(); };
        if (exited) return done();
        child.once('exit', done);
        child.kill('SIGTERM');
      }),
  };
}

/** Controllable clock for deterministic windows/cooldowns. */
export function fakeClock(start = 1_700_000_000_000) {
  let t = start;
  return {
    now: () => t,
    advance: (ms: number) => void (t += ms),
    sleep: async (ms: number) => void (t += ms),
  };
}

export const uniquePrefix = () => `t${Math.random().toString(36).slice(2, 8)}:`;
