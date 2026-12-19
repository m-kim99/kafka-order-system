/**
 * Kafka topic catalogue. Every topic has 3 partitions and is keyed by orderId,
 * which guarantees per-order ordering across the whole saga.
 */
export const TOPICS = {
  ORDER_EVENTS: 'order.events',
  INVENTORY_COMMANDS: 'inventory.commands',
  INVENTORY_EVENTS: 'inventory.events',
  PAYMENT_COMMANDS: 'payment.commands',
  PAYMENT_EVENTS: 'payment.events',
} as const;

export type TopicName = (typeof TOPICS)[keyof typeof TOPICS];

export const ALL_TOPICS: string[] = Object.values(TOPICS);

/** Dead-letter topic name for a given source topic. */
export function dltOf(topic: string): string {
  return `${topic}.DLT`;
}
