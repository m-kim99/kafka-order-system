/**
 * Throw from a handler to signal that retrying cannot help
 * (validation failure, poison message). The message goes straight to the DLT.
 */
export class NonRetryableError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'NonRetryableError';
  }
}
