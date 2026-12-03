export class ProviderError extends Error {
  constructor(
    readonly code: string,
    message: string,
    readonly retryable = false
  ) {
    super(message);
    this.name = 'ProviderError';
  }
}
export function reason(error: unknown): string {
  return error instanceof ProviderError
    ? error.message
    : error instanceof Error
      ? error.name
      : 'Operation failed';
}
