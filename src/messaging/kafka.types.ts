export type OrderCreatedEvent = {
  eventId: string;
  orderId: string;
  customerId: string;
  amount: string;
  currency: string;
  status: string;
  occurredAt: string;
  /** Attempt count carried for retry/DLQ bookkeeping (producer sets 0). */
  attempt?: number;
};

export function isOrderCreatedEvent(
  value: unknown,
): value is OrderCreatedEvent {
  if (!value || typeof value !== 'object') {
    return false;
  }
  const v = value as Record<string, unknown>;
  return (
    typeof v.eventId === 'string' &&
    typeof v.orderId === 'string' &&
    typeof v.customerId === 'string' &&
    typeof v.amount === 'string' &&
    typeof v.currency === 'string'
  );
}
