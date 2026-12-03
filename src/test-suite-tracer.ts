import { observeOperation } from './tracing.js';
import type { Observe } from './session.js';

export async function withOwnerTrace<T>(work: (observe: Observe) => Promise<T>): Promise<T> {
  return work(observeOperation);
}
