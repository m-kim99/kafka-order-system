export type Scenario = 'APPROVE' | 'DECLINE' | 'FLAKY' | 'POISON';
export type OrderStatus = 'PENDING' | 'AWAITING_PAYMENT' | 'CONFIRMED' | 'CANCELLING' | 'CANCELLED';
export type InventoryStatus = 'PENDING' | 'RESERVED' | 'REJECTED' | 'RELEASED';
export type PaymentStatus = 'NONE' | 'PENDING' | 'PAID' | 'DECLINED' | 'REFUNDED';

/** GET /api/products (inventory-service): `stock` = available units, `reserved` = held for in-flight orders. */
export interface Product {
  sku: string;
  name: string;
  price: number;
  stock: number;
  reserved: number;
}

export interface OrderItem { sku: string; quantity: number }
export interface OrderLine extends OrderItem { name: string; unitPrice: number }

/** One saga_log row as returned in GET /api/orders/:id `history`. */
export interface SagaLogDetail {
  note?: string;
  ignored?: boolean;
  inventoryStatus?: InventoryStatus;
  paymentStatus?: PaymentStatus;
  emitted?: string[];
}
export interface HistoryEntry {
  seq: number;
  eventType: string;
  fromStatus: OrderStatus | null;
  toStatus: OrderStatus;
  detail: SagaLogDetail | null;
  at: string;
}

/** order-service rowToOrder(). */
export interface Order {
  id: string;
  customerId: string;
  status: OrderStatus;
  inventoryStatus: InventoryStatus;
  paymentStatus: PaymentStatus;
  paymentScenario: Scenario;
  items: OrderItem[];
  lines: OrderLine[];
  totalAmount: number | null;
  cancelReason: string | null;
  version: number;
  createdAt: string;
  updatedAt: string;
  history?: HistoryEntry[];
}

/** payment-service GET /payments. */
export interface Payment {
  orderId: string;
  paymentId: string | null;
  amount: number;
  status: 'APPROVED' | 'DECLINED' | 'REFUNDED';
  reason: string | null;
  attempts: number;
  createdAt: string;
  updatedAt: string;
}

/** notification-service GET /notifications. */
export interface Notification {
  id: number;
  eventId: string;
  orderId: string;
  kind: 'ORDER_CONFIRMED' | 'ORDER_CANCELLED';
  channel: string;
  message: string;
  createdAt: string;
}

export interface StreamEvent {
  id?: string;
  topic: string;
  partition: number;
  offset: string;
  key: string | null;
  eventType: string | null;
  correlationId: string | null;
  source: string | null;
  occurredAt: string | null;
  payload: any;
  isDlt: boolean;
  headers: Record<string, string>;
  receivedAt?: string;
}

export interface DltRecord extends StreamEvent {
  id: string;
  originalTopic: string | null;
  error: string | null;
  replayedAt: string | null;
}

export interface HealthResp { status: 'ok' | 'degraded'; services: Record<string, { status: 'up' | 'down'; latencyMs: number | null }>; checkedAt: string }

async function http<T>(url: string, init?: RequestInit): Promise<T> {
  const res = await fetch(url, {
    ...init,
    headers: init?.body ? { 'content-type': 'application/json' } : undefined,
  });
  const text = await res.text();
  let data: any = null;
  try { data = text ? JSON.parse(text) : null; } catch { data = null; }
  if (!res.ok) {
    if (data?.error === 'upstream_unavailable') throw new Error('서비스에 연결할 수 없습니다');
    if (data?.error === 'kafka_unavailable') throw new Error('Kafka에 연결되어 있지 않습니다');
    if (res.status === 502 || res.status === 504) throw new Error(`게이트웨이 응답 없음 (HTTP ${res.status})`);
    throw new Error(data?.message ?? data?.error ?? `HTTP ${res.status}`);
  }
  if (text && data === null) throw new Error('응답 형식이 올바르지 않습니다');
  return data as T;
}

export const normProduct = (p: Product): Product => ({
  ...p,
  price: Number(p.price),
  stock: Number(p.stock),
  reserved: Number(p.reserved ?? 0),
});

export const normOrder = (o: Order): Order => ({
  ...o,
  items: o.items ?? [],
  lines: o.lines ?? [],
  totalAmount: o.totalAmount == null ? null : Number(o.totalAmount),
});

/** Lines carry name + unitPrice once inventory has reserved; before that only items exist. */
export const orderLines = (o: Order): (OrderItem & Partial<OrderLine>)[] => (o.lines?.length ? o.lines : o.items ?? []);

export const api = {
  health: () => http<HealthResp>('/api/health'),
  products: async () => (await http<Product[]>('/api/products')).map(normProduct),
  orders: async () => (await http<Order[]>('/api/orders')).map(normOrder),
  order: async (id: string) => normOrder(await http<Order>(`/api/orders/${encodeURIComponent(id)}`)),
  createOrder: (body: { customerId: string; items: OrderItem[]; paymentScenario: Scenario }) =>
    http<Order>('/api/orders', { method: 'POST', body: JSON.stringify(body) }),
  cancelOrder: (id: string) =>
    http<Order>(`/api/orders/${encodeURIComponent(id)}/cancel`, { method: 'POST', body: JSON.stringify({ reason: '고객 요청 취소' }) }),
  notifications: () => http<Notification[]>('/api/notifications'),
  payments: async () => (await http<Payment[]>('/api/payments')).map((p) => ({ ...p, amount: Number(p.amount), attempts: Number(p.attempts) })),
  recentEvents: () => http<StreamEvent[]>('/api/events/recent'),
  dlt: () => http<DltRecord[]>('/api/dlt'),
  replay: (id: string) =>
    http<{ ok: true; topic: string; replayedAt: string }>(`/api/dlt/${encodeURIComponent(id)}/replay`, { method: 'POST', body: '{}' }),
};

export const won = (n: number | null | undefined) =>
  n == null || Number.isNaN(Number(n)) ? '-' : `₩${Math.round(Number(n)).toLocaleString('ko-KR')}`;

export const timeOf = (s?: string | null) => {
  if (!s) return '-';
  const d = new Date(s);
  if (Number.isNaN(d.getTime())) return s;
  const p = (n: number, w = 2) => String(n).padStart(w, '0');
  return `${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}.${p(d.getMilliseconds(), 3)}`;
};

/** Short display id: strips a `pay_`-style prefix before truncating. */
export const shortId = (s?: string | null, n = 8) => (s ? s.replace(/^[a-z]+_/, '').slice(0, n) : '-');

/** Korean text for machine-readable cancel / decline reasons (mirrors notification-service). */
export function describeReason(reason: string | null | undefined): string {
  if (!reason) return '-';
  // The saga wraps participant reasons ("Payment failed: INSUFFICIENT_FUNDS")
  // and timeouts ("Saga timed out in AWAITING_PAYMENT").
  const wrapped = /^Payment failed:\s*(.+)$/i.exec(reason);
  if (wrapped) return describeReason(wrapped[1]);
  if (/timed out/i.test(reason)) {
    if (/AWAITING_PAYMENT/.test(reason)) return '처리 시간 초과 (결제 응답 없음)';
    if (/PENDING/.test(reason)) return '처리 시간 초과 (재고 확인 응답 없음)';
    return '처리 시간 초과';
  }
  const [code, detail] = reason.split(':', 2);
  const map: Record<string, string> = {
    OUT_OF_STOCK: '재고 부족', UNKNOWN_SKU: '존재하지 않는 상품', INVALID_QUANTITY: '잘못된 주문 수량',
    EMPTY_ORDER: '주문 상품 없음', INSUFFICIENT_FUNDS: '잔액 부족으로 결제 거절', LIMIT_EXCEEDED: '결제 한도 초과',
    INVALID_AMOUNT: '잘못된 결제 금액', PAYMENT_FAILED: '결제 실패', TIMEOUT: '처리 시간 초과',
    AMOUNT_TOO_LARGE: '주문 금액 한도 초과', ALREADY_RELEASED: '이미 반환된 재고', VOIDED: '결제 취소(미청구)',
  };
  const ko = map[code];
  if (!ko) return reason;
  return detail ? `${ko} (${detail})` : ko;
}

export const INVENTORY_STATUS_LABEL: Record<string, string> = {
  PENDING: '확인 중', RESERVED: '예약됨', REJECTED: '예약 거절', RELEASED: '해제됨',
};
export const PAYMENT_FLOW_LABEL: Record<string, string> = {
  NONE: '요청 전', PENDING: '결제 중', PAID: '결제 완료', DECLINED: '거절됨', REFUNDED: '환불됨',
};

export const TOPIC_META: Record<string, { label: string; color: string }> = {
  'order.events': { label: 'order.events', color: '#7c5cff' },
  'inventory.commands': { label: 'inventory.commands', color: '#22b8cf' },
  'inventory.events': { label: 'inventory.events', color: '#20c997' },
  'payment.commands': { label: 'payment.commands', color: '#ffa94d' },
  'payment.events': { label: 'payment.events', color: '#ff8787' },
};
export const topicColor = (t: string) => (t.endsWith('.DLT') ? '#ff4d6d' : TOPIC_META[t]?.color ?? '#adb5bd');

export const STATUS_META: Record<OrderStatus, { label: string; tone: string }> = {
  PENDING: { label: '접수됨 · 재고 확인 중', tone: 'info' },
  AWAITING_PAYMENT: { label: '결제 대기', tone: 'warn' },
  CONFIRMED: { label: '주문 확정', tone: 'ok' },
  CANCELLING: { label: '취소 중', tone: 'warn' },
  CANCELLED: { label: '취소됨', tone: 'bad' },
};
export const statusMeta = (s: string | null | undefined) =>
  (s && STATUS_META[s as OrderStatus]) || { label: s ?? '-', tone: 'muted' };
/** Statuses where the saga has settled (no spinner). */
export const TERMINAL = new Set<string>(['CONFIRMED', 'CANCELLED']);
/** order-service rejects a cancel (409) once cancellation has started. */
export const CANCELLABLE = new Set<string>(['PENDING', 'AWAITING_PAYMENT', 'CONFIRMED']);

export const PAYMENT_STATUS_META: Record<Payment['status'], { label: string; tone: string }> = {
  APPROVED: { label: '승인', tone: 'ok' },
  DECLINED: { label: '거절', tone: 'bad' },
  REFUNDED: { label: '환불', tone: 'warn' },
};
export const NOTIFICATION_KIND_LABEL: Record<Notification['kind'], string> = {
  ORDER_CONFIRMED: '주문 확정 알림',
  ORDER_CANCELLED: '주문 취소 알림',
};
