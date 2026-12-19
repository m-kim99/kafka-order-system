/**
 * Simulated payment gateway (PG). No real money moves anywhere.
 *
 * `decide` is a pure function so the behaviour of each demo scenario is
 * deterministic and unit-testable.
 */
import { NonRetryableError } from '../../../packages/common/src/index.js';

export const PAYMENT_SCENARIOS = ['APPROVE', 'DECLINE', 'FLAKY', 'POISON'] as const;
export type PaymentScenario = (typeof PAYMENT_SCENARIOS)[number];

/** Per-transaction approval limit of the simulated card. */
export const APPROVAL_LIMIT = 2_000_000;
/** FLAKY fails this many times before succeeding. */
export const FLAKY_FAILURES = 2;

export type Decision =
  | { status: 'APPROVED' }
  | { status: 'DECLINED'; reason: 'LIMIT_EXCEEDED' | 'INSUFFICIENT_FUNDS' | 'INVALID_AMOUNT' };

/** A transient gateway failure: the consumer should retry with backoff. */
export class RetryablePaymentError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'RetryablePaymentError';
  }
}

/**
 * @param scenario demo scenario chosen when the order was placed
 * @param amount   amount in KRW
 * @param attempt  1-based PG call count for this order
 */
export function decide(scenario: string, amount: number, attempt: number): Decision {
  // Amounts are whole KRW; a fractional or non-numeric amount is a malformed request.
  if (typeof amount !== 'number' || !Number.isSafeInteger(amount) || amount <= 0) {
    return { status: 'DECLINED', reason: 'INVALID_AMOUNT' };
  }
  switch (scenario) {
    case 'APPROVE':
      return amount > APPROVAL_LIMIT ? { status: 'DECLINED', reason: 'LIMIT_EXCEEDED' } : { status: 'APPROVED' };
    case 'DECLINE':
      return { status: 'DECLINED', reason: 'INSUFFICIENT_FUNDS' };
    case 'FLAKY':
      if (attempt <= FLAKY_FAILURES) {
        throw new RetryablePaymentError(`PG timeout (attempt ${attempt}/${FLAKY_FAILURES + 1})`);
      }
      return { status: 'APPROVED' };
    case 'POISON':
      throw new NonRetryableError('PG rejected malformed request (poison message)');
    default:
      throw new NonRetryableError(`unknown payment scenario: ${scenario}`);
  }
}
