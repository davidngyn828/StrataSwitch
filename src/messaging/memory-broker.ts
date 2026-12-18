import { createHash } from 'node:crypto';
import type { BrokerMessage, MessageBroker, MessageConsumer, MessageProducer, OutgoingMessage } from './broker.js';

interface Group {
  topics: Set<string>;
  /** next offset to read per `topic/partition` */
  offsets: Map<string, number>;
}

/**
 * In-process broker for tests: real partitioning by key hash, per-partition ordering, consumer
 * groups with committed offsets, redelivery on handler failure. Not for production.
 */
export class InMemoryBroker implements MessageBroker {
  /** topic → partition → log */
  readonly logs = new Map<string, BrokerMessage[][]>();
  private readonly groups = new Map<string, Group>();
  private readonly waiters = new Set<() => void>();
  /** Test hook: make the next N `send` calls fail. */
  failNextSends = 0;

  constructor(readonly partitions = 3, private readonly retryDelayMs = 5) {}

  private partitionFor(key: string): number {
    return createHash('md5').update(key).digest().readUInt32BE(0) % this.partitions;
  }

  private log(topic: string): BrokerMessage[][] {
    let l = this.logs.get(topic);
    if (!l) this.logs.set(topic, (l = Array.from({ length: this.partitions }, () => [])));
    return l;
  }

  /** Forget all messages and consumer offsets (between tests). Stop consumers first. */
  reset(): void {
    this.logs.clear();
    this.groups.clear();
    this.failNextSends = 0;
  }

  /** Everything ever produced to `topic`, in partition-then-offset order. */
  messages(topic: string): BrokerMessage[] {
    return (this.logs.get(topic) ?? []).flat();
  }

  private notify() {
    for (const w of [...this.waiters]) w();
  }

  producer(): MessageProducer {
    return {
      send: async (topic, messages: OutgoingMessage[]) => {
        if (this.failNextSends > 0) {
          this.failNextSends--;
          throw new Error('InMemoryBroker: injected send failure');
        }
        const log = this.log(topic);
        for (const m of messages) {
          const p = this.partitionFor(m.key);
          const partition = log[p]!;
          partition.push({ topic, partition: p, offset: String(partition.length), key: m.key, value: m.value, headers: m.headers ?? {} });
        }
        this.notify();
      },
      close: async () => {},
    };
  }

  consumer(): MessageConsumer {
    let running = false;
    let loops: Promise<void>[] = [];
    return {
      start: async ({ groupId, topics, handler }) => {
        const group = this.groups.get(groupId) ?? { topics: new Set(), offsets: new Map() };
        this.groups.set(groupId, group);
        topics.forEach((t) => group.topics.add(t));
        running = true;
        for (const topic of topics) {
          this.log(topic);
          for (let p = 0; p < this.partitions; p++) loops.push(this.consumeLoop(() => running, group, topic, p, handler));
        }
      },
      stop: async () => {
        running = false;
        this.notify();
        await Promise.all(loops);
        loops = [];
      },
    };
  }

  private async consumeLoop(alive: () => boolean, group: Group, topic: string, p: number, handler: (m: BrokerMessage) => Promise<void>) {
    const id = `${topic}/${p}`;
    while (alive()) {
      const log = this.log(topic)[p]!;
      const next = group.offsets.get(id) ?? 0;
      const msg = log[next];
      if (!msg) {
        await new Promise<void>((resolve) => {
          const w = () => { this.waiters.delete(w); resolve(); };
          this.waiters.add(w);
        });
        continue;
      }
      try {
        await handler(msg);
        group.offsets.set(id, next + 1); // commit only after success
      } catch {
        await new Promise((r) => setTimeout(r, this.retryDelayMs)); // redeliver same message
      }
    }
  }

  /** Resolve once every consumer group has committed everything produced so far. */
  async drained(timeoutMs = 5_000): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    for (;;) {
      let pending = 0;
      for (const g of this.groups.values()) {
        for (const t of g.topics) {
          this.log(t).forEach((log, p) => (pending += log.length - (g.offsets.get(`${t}/${p}`) ?? 0)));
        }
      }
      if (pending === 0) return;
      if (Date.now() > deadline) throw new Error(`InMemoryBroker.drained: ${pending} messages still pending`);
      await new Promise((r) => setTimeout(r, 5));
    }
  }
}
