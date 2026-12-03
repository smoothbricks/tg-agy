import { reason } from './errors.js';
import type { Observe } from './session.js';

/** Report operation failures without recording prompt bodies or protocol payloads. */
export const observeOperation: Observe = async <T>(name: string, operation: () => Promise<T>): Promise<T> => {
  try {
    return await operation();
  } catch (error) {
    process.stderr.write('tg-agy ' + name + ': ' + reason(error) + '\n');
    throw error;
  }
};

export async function traceCommand(name: string, work: (observe: Observe) => Promise<void>): Promise<void> {
  await observeOperation(name, () => work(observeOperation));
}
