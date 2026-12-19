import { useCallback, useEffect, useMemo, useState } from 'react';
import {
  api, won, timeOf, topicColor, statusMeta, TERMINAL, CANCELLABLE, TOPIC_META, orderLines,
  PAYMENT_STATUS_META, NOTIFICATION_KIND_LABEL, describeReason, shortId, INVENTORY_STATUS_LABEL, PAYMENT_FLOW_LABEL,
  type Product, type Order, type Scenario, type StreamEvent, type DltRecord, type HealthResp, type HistoryEntry,
} from './api';
import { usePoll, useEventStream } from './hooks';
import Architecture, { type Glow } from './Architecture';

const SCENARIOS: { id: Scenario; title: string; desc: string }[] = [
  { id: 'APPROVE', title: '정상 승인', desc: '결제가 바로 승인되어 주문이 확정됩니다' },
  { id: 'DECLINE', title: '잔액 부족', desc: '결제 거절 → 재고 해제 보상 트랜잭션' },
  { id: 'FLAKY', title: 'PG 일시 장애', desc: '재시도(지수 백오프) 후 결제 성공' },
  { id: 'POISON', title: '처리 불가 메시지', desc: '재시도 불가 오류 → DLT로 격리' },
];

type Toast = { id: number; kind: 'ok' | 'bad' | 'info'; text: string };

export default function App() {
  const [toasts, setToasts] = useState<Toast[]>([]);
  const toast = useCallback((kind: Toast['kind'], text: string) => {
    const id = Date.now() + Math.random();
    setToasts((t) => [...t, { id, kind, text }]);
    setTimeout(() => setToasts((t) => t.filter((x) => x.id !== id)), 3800);
  }, []);

  const [glow, setGlow] = useState<Glow>({});
  const [, force] = useState(0);
  const [counts, setCounts] = useState<Record<string, number>>({});
  const onEvent = useCallback((e: StreamEvent) => {
    setGlow((g) => ({ ...g, [e.topic]: Date.now() }));
    setCounts((c) => ({ ...c, [e.topic.replace(/\.DLT$/, '')]: (c[e.topic.replace(/\.DLT$/, '')] ?? 0) + 1 }));
    if (e.isDlt) toast('bad', `DLT 수신: ${e.eventType ?? '알 수 없는 이벤트'} (${e.topic})`);
  }, [toast]);
  const { events, connected } = useEventStream(onEvent);
  useEffect(() => { const id = setInterval(() => force((n) => n + 1), 300); return () => clearInterval(id); }, []);

  const health = usePoll(api.health, 4000);
  const products = usePoll(api.products, 3000);
  const orders = usePoll(api.orders, 1500);
  const [selected, setSelected] = useState<string | null>(null);
  const [tab, setTab] = useState<'inventory' | 'notifications' | 'payments' | 'dlt'>('inventory');
  // null = not known yet (first health check pending); false = gateway reports Kafka down or gateway unreachable.
  const kafkaUp: boolean | null = health.error ? false : health.data ? health.data.services?.kafka?.status === 'up' : null;

  return (
    <div className="app">
      <Header health={health.data} sse={connected} />
      <ConnectivityBanner health={health.data} error={health.error} />
      <main className="grid">
        <section className="card order-card">
          <OrderForm products={products.data ?? []} error={products.error} onCreated={(id) => { toast('ok', `주문이 접수되었습니다 · ${id.slice(0, 8)}`); orders.refresh(); products.refresh(); setSelected(id); }} onError={(m) => toast('bad', m)} />
        </section>
        <section className="card arch-card">
          <div className="card-head">
            <h2>아키텍처 · 실시간 흐름</h2>
            <span className="muted small">Orchestration Saga · Transactional Outbox · Idempotent Consumer</span>
          </div>
          <Architecture glow={glow} counts={counts} kafkaUp={kafkaUp} />
        </section>
        <section className="card orders-card">
          <OrdersTable orders={orders.data ?? []} error={orders.error} onSelect={setSelected} selected={selected} />
        </section>
        <section className="card stream-card">
          <EventStream events={events} connected={connected} kafkaUp={kafkaUp} onPick={(id) => id && setSelected(id)} />
        </section>
        <section className="card tabs-card">
          <div className="tabs" role="tablist">
            {([['inventory', '재고 현황'], ['notifications', '알림함'], ['payments', '결제 내역'], ['dlt', 'DLT']] as const).map(([k, l]) => (
              <button key={k} role="tab" aria-selected={tab === k} className={`tab ${tab === k ? 'active' : ''}`} onClick={() => setTab(k)}>{l}{k === 'dlt' && events.some((e) => e.isDlt) ? <span className="dot-badge" /> : null}</button>
            ))}
          </div>
          {tab === 'inventory' && <InventoryTab products={products.data ?? []} error={products.error} />}
          {tab === 'notifications' && <NotificationsTab />}
          {tab === 'payments' && <PaymentsTab />}
          {tab === 'dlt' && <DltTab toast={toast} kafkaUp={kafkaUp} />}
        </section>
      </main>
      {selected && <OrderDrawer id={selected} events={events} kafkaUp={kafkaUp} onClose={() => setSelected(null)} toast={toast} onChanged={orders.refresh} />}
      <div className="toasts">{toasts.map((t) => <div key={t.id} className={`toast ${t.kind}`}>{t.text}</div>)}</div>
    </div>
  );
}

function Header({ health, sse }: { health: HealthResp | null; sse: boolean }) {
  const names: [string, string][] = [['gateway', 'Gateway'], ['order', 'Order'], ['inventory', 'Inventory'], ['payment', 'Payment'], ['notification', 'Notification'], ['kafka', 'Kafka']];
  return (
    <header className="header">
      <div className="brand">
        <div className="logo"><span /><span /><span /></div>
        <div>
          <h1>Kafka 이벤트 기반 주문 시스템</h1>
          <p className="muted small">주문 · 재고 · 결제 · 알림 마이크로서비스 관제 대시보드</p>
        </div>
      </div>
      <div className="health">
        {names.map(([k, l]) => {
          const s = health?.services?.[k];
          const st = !health ? 'unknown' : s?.status === 'up' ? 'up' : 'down';
          return (
            <span key={k} className="health-item" title={s?.latencyMs != null ? `${s.latencyMs}ms` : undefined}>
              <i className={`dot ${st}`} />{l}
            </span>
          );
        })}
        <span className="health-item"><i className={`dot ${sse ? 'up' : 'down'}`} />SSE</span>
      </div>
    </header>
  );
}

const SERVICE_LABEL: Record<string, string> = {
  order: '주문 서비스', inventory: '재고 서비스', payment: '결제 서비스', notification: '알림 서비스', kafka: 'Kafka 브로커',
};

/** Prominent notice when the gateway, Kafka or any upstream service is unreachable. */
function ConnectivityBanner({ health, error }: { health: HealthResp | null; error: string | null }) {
  if (error) {
    return (
      <div className="banner bad" role="alert">
        <b>게이트웨이에 연결할 수 없습니다</b>
        <span>대시보드 데이터가 갱신되지 않습니다. gateway(:8080) 프로세스가 실행 중인지 확인하세요. · {error}</span>
      </div>
    );
  }
  if (!health) return null;
  const down = Object.entries(health.services ?? {}).filter(([k, v]) => k !== 'gateway' && v.status !== 'up').map(([k]) => k);
  if (!down.length) return null;
  const kafkaDown = down.includes('kafka');
  const svcDown = down.filter((k) => k !== 'kafka');
  return (
    <div className={`banner ${svcDown.length ? 'bad' : 'warn'}`} role="alert">
      <b>{down.map((k) => SERVICE_LABEL[k] ?? k).join(', ')} 연결 끊김</b>
      <span>
        {kafkaDown && 'Kafka에 연결되지 않아 실시간 이벤트 스트림과 DLT 재처리를 사용할 수 없고, 새 주문의 Saga가 진행되지 않습니다. '}
        {svcDown.length > 0 && '해당 서비스의 데이터는 표시되지 않으며 관련 API 호출이 실패합니다. '}
        <span className="muted">게이트웨이가 몇 초마다 다시 확인합니다 · {timeOf(health.checkedAt).slice(0, 8)}</span>
      </span>
    </div>
  );
}

function OrderForm({ products, error, onCreated, onError }: { products: Product[]; error: string | null; onCreated: (id: string) => void; onError: (m: string) => void }) {
  const [qty, setQty] = useState<Record<string, number>>({});
  const [scenario, setScenario] = useState<Scenario>('APPROVE');
  const [customerId, setCustomerId] = useState('customer-001');
  const [busy, setBusy] = useState(false);
  const total = products.reduce((s, p) => s + (qty[p.sku] ?? 0) * p.price, 0);
  const count = Object.values(qty).reduce((a, b) => a + b, 0);
  const step = (p: Product, d: number) => setQty((q) => ({ ...q, [p.sku]: Math.max(0, Math.min(99, (q[p.sku] ?? 0) + d)) }));

  const submit = async () => {
    const items = Object.entries(qty).filter(([, n]) => n > 0).map(([sku, quantity]) => ({ sku, quantity }));
    if (!items.length) return onError('상품을 하나 이상 담아주세요');
    setBusy(true);
    try {
      const r = await api.createOrder({ customerId, items, paymentScenario: scenario });
      setQty({});
      onCreated(r.id);
    } catch (e) {
      onError(`주문 실패: ${(e as Error).message}`);
    } finally {
      setBusy(false);
    }
  };

  return (
    <>
      <div className="card-head"><h2>주문하기</h2><span className="muted small">상품 {products.length}종</span></div>
      {!products.length && (error
        ? <div className="empty error">재고 서비스에서 상품을 불러오지 못했습니다<br /><span className="small">{error}</span></div>
        : <div className="empty">상품을 불러오는 중…</div>)}
      <div className="products">
        {products.map((p) => {
          const n = qty[p.sku] ?? 0;
          const low = p.stock <= 5;
          return (
            <div key={p.sku} className={`product ${n > 0 ? 'picked' : ''}`}>
              <div className="product-top">
                <span className="sku">{p.sku}</span>
                <span className={`stock ${p.stock === 0 ? 'out' : low ? 'low' : ''}`}>{p.stock === 0 ? '품절' : `재고 ${p.stock}`}</span>
              </div>
              <div className="product-name">{p.name}</div>
              <div className="product-bottom">
                <span className="price">{won(p.price)}</span>
                <div className="stepper">
                  <button onClick={() => step(p, -1)} disabled={n === 0} aria-label="수량 감소">−</button>
                  <span>{n}</span>
                  <button onClick={() => step(p, 1)} aria-label="수량 증가">+</button>
                </div>
              </div>
            </div>
          );
        })}
      </div>
      <div className="field">
        <label className="small muted" htmlFor="customer-id">고객 ID</label>
        <input id="customer-id" value={customerId} onChange={(e) => setCustomerId(e.target.value)} />
      </div>
      <div className="scenarios">
        <div className="small muted label">결제 시나리오</div>
        {SCENARIOS.map((s) => (
          <label key={s.id} className={`scenario ${scenario === s.id ? 'active' : ''} sc-${s.id}`}>
            <input type="radio" name="scenario" checked={scenario === s.id} onChange={() => setScenario(s.id)} />
            <div><div className="sc-title">{s.title} <code>{s.id}</code></div><div className="small muted">{s.desc}</div></div>
          </label>
        ))}
      </div>
      <div className="cart">
        <div><div className="small muted">합계 ({count}개)</div><div className="total">{won(total)}</div></div>
        <button className="primary" disabled={busy || count === 0 || !customerId.trim()} onClick={submit}>{busy ? '주문 중…' : '주문하기'}</button>
      </div>
    </>
  );
}

function Badge({ status }: { status: string }) {
  const m = statusMeta(status);
  return <span className={`badge ${m.tone}`}>{!TERMINAL.has(status) && <i className="spinner" />}{m.label}</span>;
}

function OrdersTable({ orders, error, onSelect, selected }: { orders: Order[]; error: string | null; onSelect: (id: string) => void; selected: string | null }) {
  const sorted = useMemo(() => [...orders].sort((a, b) => b.createdAt.localeCompare(a.createdAt)), [orders]);
  return (
    <>
      <div className="card-head"><h2>주문 목록</h2><span className="muted small">1.5초마다 자동 갱신 · {orders.length}건</span></div>
      {error && orders.length > 0 && <div className="inline-warn">주문 서비스 응답 없음 · 마지막으로 받은 목록을 표시합니다 ({error})</div>}
      <div className="table-wrap">
        <table className="orders-table">
          <thead><tr><th>주문 ID</th><th>고객</th><th>상품</th><th>시나리오</th><th className="r">금액</th><th>상태</th><th>생성</th></tr></thead>
          <tbody>
            {sorted.map((o) => (
              <tr key={o.id} onClick={() => onSelect(o.id)} className={selected === o.id ? 'sel' : ''}>
                <td className="mono">{o.id.slice(0, 8)}</td>
                <td>{o.customerId}</td>
                <td className="small items-cell">{orderLines(o).map((i) => `${i.name ?? i.sku}×${i.quantity}`).join(', ')}</td>
                <td><code className="sc">{o.paymentScenario ?? '-'}</code></td>
                <td className="r mono">{won(o.totalAmount)}</td>
                <td><Badge status={o.status} /></td>
                <td className="mono small muted">{timeOf(o.createdAt)}</td>
              </tr>
            ))}
          </tbody>
        </table>
        {!orders.length && <div className={`empty ${error ? 'error' : ''}`}>{error ? `주문 서비스 연결 실패 · ${error}` : '아직 주문이 없습니다. 주문하기 패널에서 첫 주문을 넣어보세요.'}</div>}
      </div>
    </>
  );
}

function OrderDrawer({ id, events, kafkaUp, onClose, toast, onChanged }: { id: string; events: StreamEvent[]; kafkaUp: boolean | null; onClose: () => void; toast: (k: Toast['kind'], t: string) => void; onChanged: () => void }) {
  const { data: order, error, refresh } = usePoll(() => api.order(id), 1500, [id]);
  const related = useMemo(() => events.filter((e) => e.correlationId === id || e.key === id).slice().reverse(), [events, id]);
  const [busy, setBusy] = useState(false);
  useEffect(() => { const k = (e: KeyboardEvent) => e.key === 'Escape' && onClose(); window.addEventListener('keydown', k); return () => window.removeEventListener('keydown', k); }, [onClose]);

  const cancel = async () => {
    setBusy(true);
    try { await api.cancelOrder(id); toast('info', '취소 요청을 보냈습니다'); refresh(); onChanged(); }
    catch (e) { toast('bad', `취소 실패: ${(e as Error).message}`); }
    finally { setBusy(false); }
  };

  const history = order?.history ?? [];
  return (
    <div className="drawer-backdrop" onClick={onClose}>
      <aside className="drawer" role="dialog" aria-modal="true" aria-label="주문 상세" onClick={(e) => e.stopPropagation()}>
        <div className="drawer-head">
          <div>
            <div className="small muted">주문 상세</div>
            <h3 className="mono">{id}</h3>
          </div>
          <button className="ghost" onClick={onClose} aria-label="닫기">✕</button>
        </div>
        {!order && (error ? <div className="empty error">주문을 불러오지 못했습니다 · {error}</div> : <div className="empty">불러오는 중…</div>)}
        {order && error && <div className="inline-warn">주문 서비스 응답 없음 · 마지막 상태를 표시합니다</div>}
        {order && (
          <>
            <div className="kv">
              <div><span>상태</span><Badge status={order.status} /></div>
              <div><span>고객</span>{order.customerId}</div>
              <div><span>결제 시나리오</span><code>{order.paymentScenario}</code></div>
              <div><span>총액</span><b>{won(order.totalAmount)}</b></div>
              <div><span>재고</span><span className="kv-val">{INVENTORY_STATUS_LABEL[order.inventoryStatus] ?? order.inventoryStatus} <code>{order.inventoryStatus}</code></span></div>
              <div><span>결제</span><span className="kv-val">{PAYMENT_FLOW_LABEL[order.paymentStatus] ?? order.paymentStatus} <code>{order.paymentStatus}</code></span></div>
              {order.cancelReason && <div className="wide"><span>취소 사유</span>{describeReason(order.cancelReason)}{describeReason(order.cancelReason) !== order.cancelReason && <code className="small">{order.cancelReason}</code>}</div>}
            </div>
            <div className="items">
              {orderLines(order).map((i) => <div key={i.sku} className="item"><span>{i.name ?? i.sku}</span><span className="muted">× {i.quantity}</span>{i.unitPrice != null && <span className="mono">{won(i.unitPrice * i.quantity)}</span>}</div>)}
            </div>
            <h4>Saga 타임라인</h4>
            <ol className="timeline">
              {history.map((h) => <TimelineItem key={h.seq} h={h} />)}
              {!history.length && <li className="tl muted">이력이 아직 없습니다</li>}
            </ol>
            <h4>관련 Kafka 이벤트 <span className="muted small">({related.length})</span></h4>
            <div className="related">
              {related.map((e) => (
                <div key={`${e.topic}-${e.partition}-${e.offset}`} className="rel">
                  <span className="chip" style={{ ['--c' as any]: topicColor(e.topic) }}>{e.topic}</span>
                  <b>{e.eventType}</b>
                  <span className="mono small muted">p{e.partition}@{e.offset}</span>
                </div>
              ))}
              {!related.length && <div className="muted small">{kafkaUp === false ? 'Kafka에 연결되지 않아 이벤트를 수신할 수 없습니다' : '이 대시보드를 연 이후 수신된 이벤트만 표시됩니다'}</div>}
            </div>
            <div className="drawer-foot">
              {!CANCELLABLE.has(order.status) && <span className="muted small grow">{order.status === 'CANCELLED' ? '이미 취소된 주문입니다' : '취소가 진행 중입니다'}</span>}
              <button className="danger" disabled={busy || !CANCELLABLE.has(order.status)} onClick={cancel}>{busy ? '요청 중…' : '주문 취소'}</button>
            </div>
          </>
        )}
      </aside>
    </div>
  );
}

function TimelineItem({ h }: { h: HistoryEntry }) {
  const d = h.detail ?? {};
  const changed = h.fromStatus !== h.toStatus;
  const tone = d.ignored ? 'muted' : statusMeta(h.toStatus).tone;
  return (
    <li className={`tl ${tone}`}>
      <div className="tl-title">
        <code>{h.eventType}</code>{' '}
        {changed
          ? <>{h.fromStatus ? `${statusMeta(h.fromStatus).label} → ` : ''}<b>{statusMeta(h.toStatus).label}</b></>
          : <span className="muted">{d.ignored ? '무시됨 (멱등 처리)' : `상태 유지 · ${statusMeta(h.toStatus).label}`}</span>}
      </div>
      {d.note && <div className="small muted">{d.note}</div>}
      {(d.inventoryStatus || d.paymentStatus || d.emitted?.length) && (
        <div className="small mono muted tl-meta">
          {[d.inventoryStatus && `재고 ${d.inventoryStatus}`, d.paymentStatus && `결제 ${d.paymentStatus}`, d.emitted?.length && `발행 ${d.emitted.join(', ')}`]
            .filter(Boolean).join(' · ')}
        </div>
      )}
      <div className="small mono muted">#{h.seq} · {timeOf(h.at)}</div>
    </li>
  );
}

function EventStream({ events, connected, kafkaUp, onPick }: { events: StreamEvent[]; connected: boolean; kafkaUp: boolean | null; onPick: (id: string | null) => void }) {
  const [filter, setFilter] = useState<string>('ALL');
  const [open, setOpen] = useState<string | null>(null);
  const topics = [...Object.keys(TOPIC_META), 'DLT'];
  const shown = events.filter((e) => filter === 'ALL' || (filter === 'DLT' ? e.isDlt : e.topic === filter)).slice(0, 150);
  return (
    <>
      <div className="card-head">
        <h2>실시간 이벤트 스트림</h2>
        {!connected
          ? <span className="live">스트림 재연결 중…</span>
          : kafkaUp === false
            ? <span className="live off">Kafka 연결 끊김</span>
            : <span className="live on">LIVE</span>}
      </div>
      <div className="filters">
        <button className={`filter ${filter === 'ALL' ? 'active' : ''}`} onClick={() => setFilter('ALL')}>전체</button>
        {topics.map((t) => (
          <button key={t} className={`filter ${filter === t ? 'active' : ''}`} style={{ ['--c' as any]: t === 'DLT' ? '#ff4d6d' : topicColor(t) }} onClick={() => setFilter(t)}>
            <i />{t}
          </button>
        ))}
      </div>
      <div className="stream">
        {shown.map((e) => {
          const k = `${e.topic}-${e.partition}-${e.offset}`;
          return (
            <div key={k} className={`ev ${e.isDlt ? 'dlt' : ''}`} onClick={() => setOpen(open === k ? null : k)}>
              <div className="ev-row">
                <span className="chip" style={{ ['--c' as any]: topicColor(e.topic) }}>{e.topic}</span>
                <b className="ev-type">{e.eventType ?? '(unknown)'}</b>
                <button className="link mono small" onClick={(x) => { x.stopPropagation(); onPick(e.correlationId); }}>{e.correlationId?.slice(0, 8) ?? '-'}</button>
                <span className="mono small muted ev-meta">{e.source ?? '?'} · p{e.partition}@{e.offset}</span>
                <span className="mono small muted">{timeOf(e.occurredAt ?? e.receivedAt)}</span>
              </div>
              {open === k && <pre className="json">{JSON.stringify({ headers: e.headers, payload: e.payload }, null, 2)}</pre>}
            </div>
          );
        })}
        {!shown.length && (kafkaUp === false
          ? <div className="empty error">Kafka 브로커에 연결되지 않아 이벤트를 수신할 수 없습니다.<br /><span className="small muted">브로커가 올라오면 자동으로 다시 연결됩니다.</span></div>
          : <div className="empty">{events.length ? '선택한 토픽의 이벤트가 없습니다' : '이벤트를 기다리는 중입니다… 주문을 넣으면 여기에 흐름이 표시됩니다'}</div>)}
      </div>
    </>
  );
}

function InventoryTab({ products, error }: { products: Product[]; error: string | null }) {
  const max = Math.max(1, ...products.map((p) => p.stock + p.reserved));
  return (
    <div className="inv">
      {products.map((p) => (
        <div key={p.sku} className="inv-row">
          <div className="inv-name"><b>{p.name}</b><span className="mono small muted">{p.sku}</span></div>
          <div className="bar"><span style={{ width: `${(p.stock / max) * 100}%` }} className={p.stock <= 5 ? 'low' : ''} />{p.reserved ? <span className="reserved" style={{ width: `${(p.reserved / max) * 100}%` }} /> : null}</div>
          <div className="inv-num mono">{p.stock === 0 ? <span className="out">품절</span> : p.stock}{p.reserved ? <span className="muted small"> (+{p.reserved} 예약)</span> : null}</div>
        </div>
      ))}
      {!products.length && <div className={`empty ${error ? 'error' : ''}`}>{error ? `재고 서비스 연결 실패 · ${error}` : '재고 정보가 없습니다'}</div>}
    </div>
  );
}

function NotificationsTab() {
  const { data, error } = usePoll(api.notifications, 2000);
  const list = data ?? [];
  return (
    <div className="list">
      {list.map((n) => (
        <div key={n.id} className="notif">
          <div className={`notif-icon ${n.kind === 'ORDER_CANCELLED' ? 'bad' : 'ok'}`}>{n.kind === 'ORDER_CANCELLED' ? '✕' : '✓'}</div>
          <div className="grow">
            <div className="notif-title">{NOTIFICATION_KIND_LABEL[n.kind] ?? n.kind}</div>
            <div className="small">{n.message}</div>
            <div className="small muted mono">{shortId(n.orderId)} · {n.channel} · {timeOf(n.createdAt)}</div>
          </div>
        </div>
      ))}
      {!list.length && <div className={`empty ${error ? 'error' : ''}`}>{error ? `알림 서비스 연결 실패 · ${error}` : data ? '알림함이 비어 있습니다' : '불러오는 중…'}</div>}
    </div>
  );
}

function PaymentsTab() {
  const { data, error } = usePoll(api.payments, 2000);
  const list = data ?? [];
  return (
    <div className="table-wrap">
      <table className="payments-table">
        <thead><tr><th>결제 ID</th><th>주문</th><th className="r">금액</th><th>상태</th><th>사유</th><th>시도</th><th>시각</th></tr></thead>
        <tbody>
          {list.map((p) => (
            <tr key={p.orderId}>
              <td className="mono" title={p.paymentId ?? undefined}>{shortId(p.paymentId)}</td>
              <td className="mono">{shortId(p.orderId)}</td>
              <td className="r mono">{won(p.amount)}</td>
              <td><span className={`badge ${PAYMENT_STATUS_META[p.status]?.tone ?? 'muted'}`}>{PAYMENT_STATUS_META[p.status]?.label ?? p.status}</span></td>
              <td className="small muted" title={p.reason ?? undefined}>{describeReason(p.reason)}</td>
              <td className="mono">{p.attempts}</td>
              <td className="mono small muted">{timeOf(p.updatedAt)}</td>
            </tr>
          ))}
        </tbody>
      </table>
      {!list.length && <div className={`empty ${error ? 'error' : ''}`}>{error ? `결제 서비스 연결 실패 · ${error}` : data ? '결제 내역이 없습니다' : '불러오는 중…'}</div>}
    </div>
  );
}

function DltTab({ toast, kafkaUp }: { toast: (k: Toast['kind'], t: string) => void; kafkaUp: boolean | null }) {
  const { data, error, refresh } = usePoll(api.dlt, 2000);
  const [busy, setBusy] = useState<string | null>(null);
  const replay = async (d: DltRecord) => {
    setBusy(d.id);
    try { const r = await api.replay(d.id); toast('ok', `${r.topic} 으로 재처리 발행했습니다`); refresh(); }
    catch (e) { toast('bad', `재처리 실패: ${(e as Error).message}`); }
    finally { setBusy(null); }
  };
  const list = data ?? [];
  return (
    <div className="list">
      {list.map((d) => (
        <div key={d.id} className="dlt-item">
          <div className="dlt-top">
            <span className="chip" style={{ ['--c' as any]: '#ff4d6d' }}>{d.topic}</span>
            <b>{d.eventType ?? '(unknown)'}</b>
            <span className="mono small muted">{shortId(d.correlationId)}</span>
            <span className="grow" />
            {d.replayedAt && <span className="badge ok">재처리됨 {timeOf(d.replayedAt)}</span>}
            <button className="secondary" disabled={busy === d.id || kafkaUp === false} title={kafkaUp === false ? 'Kafka 연결이 필요합니다' : undefined} onClick={() => replay(d)}>{busy === d.id ? '발행 중…' : '재처리'}</button>
          </div>
          <div className="dlt-err">{d.error ?? '오류 정보 없음'}</div>
          <div className="small muted mono">원본 {d.originalTopic ?? '-'} · p{d.headers?.originalPartition ?? '?'}@{d.headers?.originalOffset ?? '?'} · 실패 {timeOf(d.headers?.failedAt)}</div>
        </div>
      ))}
      {kafkaUp === false && list.length > 0 && <div className="inline-warn">Kafka 연결이 끊겨 재처리를 발행할 수 없습니다</div>}
      {!list.length && <div className={`empty ${error || kafkaUp === false ? 'error' : ''}`}>
        {error ? `DLT 조회 실패 · ${error}`
          : kafkaUp === false ? <>Kafka에 연결되지 않아 DLT 토픽을 읽을 수 없습니다.<br /><span className="small muted">브로커가 연결되면 *.DLT 토픽의 메시지가 여기에 표시됩니다.</span></>
          : 'DLT가 비어 있습니다 · POISON 시나리오로 주문해 보세요'}
      </div>}
    </div>
  );
}
