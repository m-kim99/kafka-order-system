import { describe, it, expect } from 'vitest';
import { NonRetryableError } from '../../../packages/common/src/index.js';
import { decide, RetryablePaymentError, APPROVAL_LIMIT } from '../src/simulator.js';

describe('payment simulator decide()', () => {
  it('APPROVE approves amounts up to the limit', () => {
    expect(decide('APPROVE', 59_000, 1)).toEqual({ status: 'APPROVED' });
    expect(decide('APPROVE', APPROVAL_LIMIT, 1)).toEqual({ status: 'APPROVED' });
  });

  it('APPROVE declines amounts over 2,000,000 KRW with LIMIT_EXCEEDED', () => {
    expect(decide('APPROVE', APPROVAL_LIMIT + 1, 1)).toEqual({ status: 'DECLINED', reason: 'LIMIT_EXCEEDED' });
  });

  it('DECLINE always declines with INSUFFICIENT_FUNDS', () => {
    expect(decide('DECLINE', 1000, 1)).toEqual({ status: 'DECLINED', reason: 'INSUFFICIENT_FUNDS' });
  });

  it('FLAKY throws a retryable error on attempts 1-2 then approves', () => {
    expect(() => decide('FLAKY', 1000, 1)).toThrow(RetryablePaymentError);
    expect(() => decide('FLAKY', 1000, 2)).toThrow(RetryablePaymentError);
    expect(decide('FLAKY', 1000, 3)).toEqual({ status: 'APPROVED' });
  });

  it('FLAKY errors are not NonRetryable', () => {
    try {
      decide('FLAKY', 1000, 1);
    } catch (err) {
      expect(err).not.toBeInstanceOf(NonRetryableError);
    }
  });

  it('POISON throws NonRetryableError (goes to DLT)', () => {
    expect(() => decide('POISON', 1000, 1)).toThrow(NonRetryableError);
  });

  it('unknown scenario is non-retryable', () => {
    expect(() => decide('WHATEVER', 1000, 1)).toThrow(NonRetryableError);
  });

  it('declines invalid amounts', () => {
    expect(decide('APPROVE', 0, 1)).toEqual({ status: 'DECLINED', reason: 'INVALID_AMOUNT' });
  });
});
