/** Korean notification templates (pure functions, unit-tested). */

const KRW = new Intl.NumberFormat('ko-KR');

/** Short, human-friendly order reference (first 8 chars of the UUID). */
export function shortId(orderId: string): string {
  return orderId.slice(0, 8);
}

export function formatKrw(amount: number): string {
  return `₩${KRW.format(amount)}`;
}

/** Translate machine-readable cancellation reasons into Korean. */
export function describeReason(reason: string | undefined | null): string {
  if (!reason) return '알 수 없는 사유';
  // The saga wraps participant reasons, e.g. "Payment failed: INSUFFICIENT_FUNDS".
  const paymentFailed = /^Payment failed:\s*(.+)$/i.exec(reason);
  if (paymentFailed) return describeReason(paymentFailed[1]);
  // Timeout sweeper reasons, e.g. "Saga timed out in AWAITING_PAYMENT".
  if (/timed out/i.test(reason)) {
    if (/AWAITING_PAYMENT/.test(reason)) return '처리 시간 초과 (결제 응답 없음)';
    if (/PENDING/.test(reason)) return '처리 시간 초과 (재고 확인 응답 없음)';
    return '처리 시간 초과';
  }
  const [code, detail] = reason.split(':', 2);
  switch (code) {
    case 'OUT_OF_STOCK':
      return detail ? `재고 부족 (${detail})` : '재고 부족';
    case 'UNKNOWN_SKU':
      return detail ? `존재하지 않는 상품 (${detail})` : '존재하지 않는 상품';
    case 'INVALID_QUANTITY':
      return '잘못된 주문 수량';
    case 'EMPTY_ORDER':
      return '주문 상품 없음';
    case 'AMOUNT_TOO_LARGE':
      return '주문 금액 한도 초과';
    case 'ALREADY_RELEASED':
      return '이미 반환된 재고';
    case 'INSUFFICIENT_FUNDS':
      return '잔액 부족으로 결제 거절';
    case 'LIMIT_EXCEEDED':
      return '결제 한도 초과';
    case 'INVALID_AMOUNT':
      return '잘못된 결제 금액';
    case 'VOIDED':
      return '결제 취소';
    case 'PAYMENT_FAILED':
      return '결제 실패';
    case 'TIMEOUT':
      return '처리 시간 초과';
    default:
      return reason;
  }
}

export function confirmedMessage(orderId: string, totalAmount: number): string {
  return `주문 ${shortId(orderId)}이 확정되었습니다. 결제 금액 ${formatKrw(totalAmount)}`;
}

export function cancelledMessage(orderId: string, reason: string | undefined | null): string {
  return `주문 ${shortId(orderId)}이 취소되었습니다. 사유: ${describeReason(reason)}`;
}
