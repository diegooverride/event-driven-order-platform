import { AsyncLocalStorage } from 'node:async_hooks';
import { randomUUID } from 'node:crypto';

export const CORRELATION_HEADER = 'x-correlation-id';

type Store = { correlationId: string };

const storage = new AsyncLocalStorage<Store>();

export function runWithCorrelationId<T>(
  correlationId: string | undefined,
  fn: () => T,
): T {
  const id = correlationId?.trim() || randomUUID();
  return storage.run({ correlationId: id }, fn);
}

export function getCorrelationId(): string | undefined {
  return storage.getStore()?.correlationId;
}

export function requireCorrelationId(): string {
  return getCorrelationId() ?? randomUUID();
}
