/**
 * Minimal broker contract. Semantics every implementation must honour:
 *  - messages with the same key land on the same partition and are handled in order;
 *  - delivery is at-least-once: the offset advances only after `handler` resolves;
 *  - if `handler` throws, the same message is redelivered (blocking its partition).
 */
export interface OutgoingMessage {
  key: string;
  value: string;
  headers?: Record<string, string>;
}

export interface BrokerMessage {
  topic: string;
  partition: number;
  offset: string;
  key: string | null;
  value: string;
  headers: Record<string, string>;
}

export interface MessageProducer {
  /** Resolves only once the broker has acknowledged every message. Throws otherwise. */
  send(topic: string, messages: OutgoingMessage[]): Promise<void>;
  close(): Promise<void>;
}

export interface MessageConsumer {
  start(opts: { groupId: string; topics: string[]; handler: (m: BrokerMessage) => Promise<void> }): Promise<void>;
  stop(): Promise<void>;
}

export interface MessageBroker {
  producer(): MessageProducer;
  consumer(): MessageConsumer;
}
