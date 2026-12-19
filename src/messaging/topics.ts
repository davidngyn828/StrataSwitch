/** Outbound commands (Fintech Core → providers), partitioned by entity id. */
export const COMMAND_TOPICS = {
  payments: 'commands.payments.outbound',
  kyc: 'commands.kyc.outbound',
} as const;

export const ALL_COMMAND_TOPICS: readonly string[] = Object.values(COMMAND_TOPICS);

/** Canonical topics are defined next to their schemas in `src/canonical/events.schema.ts`. */
export const CORE_EVENT_TOPICS = ['core.events.kyc', 'core.events.payment'] as const;

/** Operational (non-business) events for humans and alerting, not for Fintech Core's state machine. */
export const OPS_TOPICS = { reconciliation: 'ops.reconciliation' } as const;
