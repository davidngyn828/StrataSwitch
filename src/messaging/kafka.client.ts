import { Kafka, logLevel, type Consumer, type Producer } from 'kafkajs';
import type { BrokerMessage, MessageBroker, MessageConsumer, MessageProducer } from './broker.js';

export interface KafkaBrokerOptions {
  brokers: string[];
  clientId: string;
}

const toHeaders = (h: Record<string, string> | undefined) => h ?? {};

/**
 * Kafka/Redpanda implementation of the broker contract.
 * NOTE: not covered by automated tests in this repo (they run against InMemoryBroker); verify against
 * `docker compose up` before relying on it.
 */
export class KafkaBroker implements MessageBroker {
  private readonly kafka: Kafka;

  constructor(opts: KafkaBrokerOptions) {
    this.kafka = new Kafka({ clientId: opts.clientId, brokers: opts.brokers, logLevel: logLevel.WARN });
  }

  /** Create topics if missing. Partition count bounds consumer parallelism per topic. */
  async ensureTopics(topics: string[], numPartitions = 6): Promise<void> {
    const admin = this.kafka.admin();
    await admin.connect();
    try {
      await admin.createTopics({ topics: topics.map((topic) => ({ topic, numPartitions })), waitForLeaders: true });
    } finally {
      await admin.disconnect();
    }
  }

  producer(): MessageProducer {
    let producer: Producer | undefined;
    const connected = async () => {
      if (!producer) {
        producer = this.kafka.producer({ idempotent: true, maxInFlightRequests: 1 });
        await producer.connect();
      }
      return producer;
    };
    return {
      send: async (topic, messages) => {
        const p = await connected();
        await p.send({ topic, acks: -1, messages: messages.map((m) => ({ key: m.key, value: m.value, headers: toHeaders(m.headers) })) });
      },
      close: async () => void (await producer?.disconnect()),
    };
  }

  consumer(): MessageConsumer {
    let consumer: Consumer | undefined;
    return {
      start: async ({ groupId, topics, handler }) => {
        consumer = this.kafka.consumer({ groupId });
        await consumer.connect();
        for (const topic of topics) await consumer.subscribe({ topic, fromBeginning: true });
        await consumer.run({
          // A throw here makes kafkajs retry the message without committing its offset.
          eachMessage: async ({ topic, partition, message }) => {
            const headers: Record<string, string> = {};
            for (const [k, v] of Object.entries(message.headers ?? {})) if (v != null) headers[k] = v.toString();
            const m: BrokerMessage = {
              topic, partition, offset: message.offset,
              key: message.key?.toString() ?? null,
              value: message.value?.toString() ?? '',
              headers,
            };
            await handler(m);
          },
        });
      },
      stop: async () => void (await consumer?.disconnect()),
    };
  }
}
