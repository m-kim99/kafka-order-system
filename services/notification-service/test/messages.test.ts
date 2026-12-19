import { describe, it, expect } from 'vitest';
import { confirmedMessage, cancelledMessage, describeReason } from '../src/messages.js';

const ORDER = '3f2a9c1e-0000-4000-8000-000000000000';

describe('notification messages', () => {
  it('formats a confirmation with KRW amount', () => {
    expect(confirmedMessage(ORDER, 1_234_000)).toBe('주문 3f2a9c1e이 확정되었습니다. 결제 금액 ₩1,234,000');
  });

  it('translates cancellation reasons to Korean', () => {
    expect(cancelledMessage(ORDER, 'OUT_OF_STOCK:LT-008')).toBe(
      '주문 3f2a9c1e이 취소되었습니다. 사유: 재고 부족 (LT-008)',
    );
    expect(describeReason('INSUFFICIENT_FUNDS')).toBe('잔액 부족으로 결제 거절');
    expect(describeReason('LIMIT_EXCEEDED')).toBe('결제 한도 초과');
    expect(describeReason(undefined)).toBe('알 수 없는 사유');
    expect(describeReason('SOMETHING_ELSE')).toBe('SOMETHING_ELSE');
  });
});

describe('describeReason — saga-wrapped reasons', () => {
  it('unwraps payment failures', () => {
    expect(describeReason('Payment failed: INSUFFICIENT_FUNDS')).toBe('잔액 부족으로 결제 거절');
    expect(describeReason('Payment failed: LIMIT_EXCEEDED')).toBe('결제 한도 초과');
  });
  it('translates saga timeouts', () => {
    expect(describeReason('Saga timed out in AWAITING_PAYMENT')).toBe('처리 시간 초과 (결제 응답 없음)');
    expect(describeReason('Saga timed out in PENDING')).toBe('처리 시간 초과 (재고 확인 응답 없음)');
  });
  it('keeps free-text customer reasons', () => {
    expect(describeReason('고객 요청')).toBe('고객 요청');
  });
});
