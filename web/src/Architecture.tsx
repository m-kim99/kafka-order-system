import { topicColor } from './api';

export type Glow = Record<string, number>;

interface Node { id: string; label: string; sub: string; x: number; y: number }
const NODES: Node[] = [
  { id: 'order', label: 'Order Service', sub: ':3001 · Saga 오케스트레이터', x: 130, y: 70 },
  { id: 'inventory', label: 'Inventory Service', sub: ':3002 · 재고 예약/해제', x: 490, y: 70 },
  { id: 'payment', label: 'Payment Service', sub: ':3003 · 결제/환불', x: 130, y: 330 },
  { id: 'notification', label: 'Notification Service', sub: ':3004 · 알림 발송', x: 490, y: 330 },
];
const BUS = { x: 40, y: 175, w: 540, h: 70 };

// edge: service -> topic lane (produce) or topic -> service (consume)
interface Edge { from: string; topic: string; dir: 'out' | 'in'; dx: number }
const EDGES: Edge[] = [
  { from: 'order', topic: 'order.events', dir: 'out', dx: -40 },
  { from: 'order', topic: 'inventory.commands', dir: 'out', dx: -10 },
  { from: 'order', topic: 'payment.commands', dir: 'out', dx: 20 },
  { from: 'order', topic: 'inventory.events', dir: 'in', dx: 50 },
  { from: 'order', topic: 'payment.events', dir: 'in', dx: 80 },
  { from: 'inventory', topic: 'inventory.commands', dir: 'in', dx: -30 },
  { from: 'inventory', topic: 'inventory.events', dir: 'out', dx: 10 },
  { from: 'payment', topic: 'payment.commands', dir: 'in', dx: -30 },
  { from: 'payment', topic: 'payment.events', dir: 'out', dx: 10 },
  { from: 'notification', topic: 'order.events', dir: 'in', dx: -40 },
  { from: 'notification', topic: 'payment.events', dir: 'in', dx: 0 },
  { from: 'notification', topic: 'inventory.events', dir: 'in', dx: 40 },
];
const TOPIC_ORDER = ['order.events', 'inventory.commands', 'inventory.events', 'payment.commands', 'payment.events'];

export default function Architecture({ glow, counts, kafkaUp = null }: { glow: Glow; counts: Record<string, number>; kafkaUp?: boolean | null }) {
  const now = Date.now();
  const active = (t: string) => (glow[t] ?? 0) > now - 1200;
  const dltActive = Object.keys(glow).some((k) => k.endsWith('.DLT') && glow[k] > now - 1500);
  const nodeById = Object.fromEntries(NODES.map((n) => [n.id, n]));
  const laneX = (t: string) => BUS.x + 52 + TOPIC_ORDER.indexOf(t) * ((BUS.w - 104) / 4);

  return (
    <svg className="arch" viewBox="0 0 620 420" role="img" aria-label="서비스 아키텍처 다이어그램">
      <defs>
        <filter id="glow" x="-50%" y="-50%" width="200%" height="200%">
          <feGaussianBlur stdDeviation="3.5" result="b" />
          <feMerge><feMergeNode in="b" /><feMergeNode in="SourceGraphic" /></feMerge>
        </filter>
        <linearGradient id="bus" x1="0" x2="1">
          <stop offset="0" stopColor="#1c1f2e" /><stop offset="1" stopColor="#24283b" />
        </linearGradient>
        <marker id="arrow" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="5" markerHeight="5" orient="auto-start-reverse">
          <path d="M0,0 L10,5 L0,10 z" fill="context-stroke" />
        </marker>
      </defs>

      {EDGES.map((e, i) => {
        const n = nodeById[e.from];
        const top = n.y < BUS.y;
        const sx = n.x + e.dx;
        const sy = top ? n.y + 32 : n.y - 32;
        const tx = laneX(e.topic);
        const ty = top ? BUS.y : BUS.y + BUS.h;
        const my = (sy + ty) / 2;
        const d = `M${sx},${sy} C${sx},${my} ${tx},${my} ${tx},${ty}`;
        const on = active(e.topic);
        const color = topicColor(e.topic);
        return (
          <path
            key={i}
            d={d}
            className={`edge ${on ? 'on' : ''}`}
            stroke={on ? color : '#3a3f58'}
            markerEnd={e.dir === 'out' ? 'url(#arrow)' : undefined}
            markerStart={e.dir === 'in' ? 'url(#arrow)' : undefined}
            filter={on ? 'url(#glow)' : undefined}
          />
        );
      })}

      <rect x={BUS.x} y={BUS.y} width={BUS.w} height={BUS.h} rx="14" fill="url(#bus)" stroke={dltActive || kafkaUp === false ? '#ff4d6d' : '#3a3f58'} className={`bus ${dltActive ? 'dlt' : ''} ${kafkaUp === false ? 'down' : ''}`} />
      <text x={BUS.x + 12} y={BUS.y - 8} className="bus-label">Apache Kafka · 3 partitions / topic · key = orderId</text>
      {kafkaUp === false && <text x={BUS.x + BUS.w - 12} y={BUS.y - 8} textAnchor="end" className="bus-down">● 브로커 연결 끊김</text>}
      {TOPIC_ORDER.map((t) => {
        const x = laneX(t);
        const on = active(t);
        return (
          <g key={t} className={on ? 'lane on' : 'lane'}>
            <circle cx={x} cy={BUS.y + 14} r={on ? 7 : 5} fill={topicColor(t)} filter={on ? 'url(#glow)' : undefined} />
            <text x={x} y={BUS.y + 34} textAnchor="middle" className="lane-label">
              <tspan x={x}>{t.split('.')[0]}</tspan>
              <tspan x={x} dy="12">.{t.split('.')[1]}</tspan>
            </text>
            <text x={x} y={BUS.y + 63} textAnchor="middle" className="lane-count">{counts[t] ?? 0}건</text>
          </g>
        );
      })}

      {NODES.map((n) => (
        <g key={n.id} className="node">
          <rect x={n.x - 100} y={n.y - 32} width="200" height="64" rx="12" />
          <text x={n.x} y={n.y - 4} textAnchor="middle" className="node-label">{n.label}</text>
          <text x={n.x} y={n.y + 15} textAnchor="middle" className="node-sub">{n.sub}</text>
        </g>
      ))}
      <text x="310" y="412" textAnchor="middle" className={`legend ${kafkaUp === false ? 'down' : ''}`}>
        {kafkaUp === false ? 'Kafka에 연결되지 않아 실시간 흐름을 표시할 수 없습니다'
          : dltActive ? '⚠ DLT로 이동된 메시지가 있습니다' : '이벤트가 도착하면 해당 토픽의 연결선이 빛납니다'}
      </text>
    </svg>
  );
}
