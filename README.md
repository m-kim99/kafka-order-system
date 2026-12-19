# Kafka 이벤트 기반 주문 시스템

여러 마이크로서비스가 **Apache Kafka**로 이벤트와 명령을 주고받으며 주문을 처리하는 실습 프로젝트입니다.
주문 서비스가 **오케스트레이션 사가(Saga)** 로 재고 예약 → 결제 → 확정 흐름을 조율하고, 중간에 실패하면 **보상 트랜잭션**(재고 반환, 결제 환불)으로 일관성을 되돌립니다.

실서비스에서 마주치는 문제를 일부러 재현할 수 있게 만들었습니다.

- 재고 부족, 결제 거절, 한도 초과
- 일시적 장애(재시도 후 성공)와 독성 메시지(DLT로 격리)
- 사가 타임아웃과 그 뒤에 늦게 도착한 결제(자동 환불)
- 중복 메시지(멱등 소비)

React 대시보드에서 주문을 넣고, 토픽을 오가는 이벤트를 SSE로 실시간 확인하고, DLT 메시지를 한 번에 재처리할 수 있습니다.

---

## 스크린샷

실제 서비스 5개를 띄우고 주문을 넣은 상태에서 캡처한 화면입니다.

![대시보드 전체 화면](docs/screenshots/dashboard.png)
*대시보드: 상품 주문, 아키텍처 위 실시간 흐름, 토픽별 이벤트 스트림, 주문 목록을 한 화면에서 봅니다.*

![주문 상세 드로어](docs/screenshots/order-drawer.png)
*주문 상세: POISON 주문이 타임아웃 → 재고 반환 → `CompensationTimeout`을 거쳐 취소되는 사가 타임라인입니다.*

![DLT 탭](docs/screenshots/dlt-tab.png)
*DLT 탭: `payment.commands.DLT`에 격리된 독성 메시지와 원본 위치, 오류, 재처리 버튼입니다.*

<img src="docs/screenshots/mobile.png" alt="모바일 화면" width="320">

*모바일 화면(390px 폭): 서비스 상태 칩이 줄바꿈되고 패널이 한 열로 쌓이며, 상품 카드는 두 열로 줄어듭니다.*

---

## 기술 스택과 선택 이유

| 영역 | 기술 | 선택 이유 |
|---|---|---|
| 런타임/언어 | **TypeScript (ESM) + Node.js 22** | 서비스, 공통 라이브러리, 프런트엔드를 한 언어와 한 타입 체계로 관리합니다. `strict` 모드와 `NodeNext` 모듈 해석을 씁니다. |
| 메시징 | **Apache Kafka (KRaft)** + **kafkajs 2.2.4** | 순수 JS 클라이언트라 네이티브 빌드 없이 바로 실행됩니다. 토픽은 3개 파티션이고 키는 `orderId`입니다. |
| HTTP | **Fastify 5** | 가볍고 빠르며 스키마/플러그인 생태계가 좋습니다. 모든 서비스가 `GET /health`를 공통으로 제공합니다. |
| 저장소 | **PostgreSQL 16, 서비스별 DB** | Database-per-service 원칙을 따릅니다. `orders`, `inventory`, `payments`, `notifications` DB를 각 서비스가 단독으로 소유합니다. |
| 검증 | **zod** | API 요청 본문(주문 생성, 취소)을 런타임에 검증하고 타입도 함께 얻습니다. |
| 로깅 | **pino** | 구조화된 JSON 로그를 남깁니다. `orderId`, 이벤트 타입, 상태 전이가 필드로 찍힙니다. |
| 대시보드 | **React + Vite** | 주문, 사가 이력, 실시간 이벤트, 재고/알림/결제/DLT 탭을 보여 줍니다. |
| 테스트 | **vitest**, **node:test** | 순수 함수(사가 리듀서, 결제 시뮬레이터 등)는 단위 테스트, 핸들러·아웃박스·스위퍼는 실제 PostgreSQL 통합 테스트로 검증합니다. 전체 시스템은 `tests/e2e/run.ts`가 실제 서비스 프로세스를 띄워 확인합니다. |
| 테스트용 브로커 | **dev-kafka** (`tools/dev-kafka`) | Kafka 와이어 프로토콜을 말하는 인메모리 단일 노드 **테스트 더블**입니다. Docker나 Apache Kafka를 띄울 수 없는 환경에서 실제 kafkajs 클라이언트로 서비스를 끝까지 돌려 보기 위한 것이며, 운영용이 아닙니다. |

> **참고:** kafkajs는 현재 유지보수(maintenance) 모드입니다. 운영 환경이라면 Confluent가 관리하는 **`@confluentinc/kafka-javascript`** 로 옮기는 것을 고려하세요. kafkajs 호환 API를 제공하므로 `packages/common/src/kafka.ts`, `consumer.ts`, `outbox.ts`만 바꾸면 거의 그대로 교체할 수 있습니다.

---

## 아키텍처

```mermaid
flowchart LR
    UI["React 대시보드<br/>(Vite 빌드)"] -->|"HTTP /api/*"| GW["gateway :8080<br/>API 프록시 · SSE · DLT 재처리"]

    GW -->|"REST 프록시"| ORD["order-service :3001<br/>사가 오케스트레이터"]
    GW -->|"REST 프록시"| INV["inventory-service :3002"]
    GW -->|"REST 프록시"| PAY["payment-service :3003<br/>모의 PG"]
    GW -->|"REST 프록시"| NOTI["notification-service :3004"]

    subgraph K["Kafka (KRaft, 토픽당 3 파티션)"]
        OE[["order.events"]]
        IC[["inventory.commands"]]
        IE[["inventory.events"]]
        PC[["payment.commands"]]
        PE[["payment.events"]]
        DLT[["*.DLT"]]
    end

    ORD -- outbox --> OE
    ORD -- outbox --> IC
    ORD -- outbox --> PC
    IC --> INV
    INV -- outbox --> IE
    IE --> ORD
    PC --> PAY
    PAY -- outbox --> PE
    PE --> ORD
    OE --> NOTI

    INV -. "처리 실패" .-> DLT
    PAY -. "처리 실패" .-> DLT
    GW -. "모든 토픽 구독 → SSE" .-> K
    GW -. "재처리: 원래 토픽으로 재발행" .-> K

    ORD --- DB1[("orders")]
    INV --- DB2[("inventory")]
    PAY --- DB3[("payments")]
    NOTI --- DB4[("notifications")]
```

- **order-service**: 주문 API와 사가 오케스트레이터입니다. 상태 전이는 순수 함수 `reduce()`(`saga.ts`)가 결정하고, `orders.ts`가 주문 생성, 행 잠금, 저장, 아웃박스, `saga_log` 기록, 타임아웃 스위퍼를 맡습니다. `main.ts`는 HTTP 라우트, 컨슈머, 릴레이, 스위퍼 타이머를 연결하는 배선만 합니다.
- **inventory-service**: 재고 예약과 반환을 처리합니다(`handlers.ts` → `inventory.ts`). 상품 9종이 시드로 들어 있습니다. 그중 한정판 키보드는 재고 2개, 노트북은 249만 원이라 재고 부족과 한도 초과를 쉽게 재현할 수 있습니다.
- **payment-service**: 모의 PG입니다(`handlers.ts` → `simulator.ts`). 실제 결제는 일어나지 않습니다. 시나리오별로 승인, 거절, 일시 장애, 독성 메시지를 흉내 냅니다.
- **notification-service**: `order.events`를 구독해서 주문 확정과 취소 알림을 한국어 문구로 저장합니다(`handlers.ts` → `messages.ts`).

각 참여 서비스의 메시지 처리 로직은 `handlers.ts`에서 핸들러 맵으로 내보내고, `main.ts`는 이를 `startConsumer`에 등록하는 배선만 합니다. 통합 테스트도 서비스가 실제로 등록하는 바로 그 함수를 호출합니다.
- **gateway**: 각 서비스 REST API를 `/api/*`로 묶어 프록시하고, 빌드된 대시보드를 정적 파일로 서빙합니다. 별도 컨슈머 그룹으로 모든 토픽과 DLT를 구독해 SSE(`/api/events/stream`)로 흘려 주고, DLT 메시지 재처리 API를 제공합니다.

---

## 토픽과 이벤트

모든 토픽은 **파티션 3개**이고 메시지 키는 **`orderId`** 입니다. 각 토픽에는 데드 레터 토픽 `<토픽>.DLT`가 함께 만들어집니다.

| 토픽 | 발행 | 구독 | 메시지 타입 | 페이로드 |
|---|---|---|---|---|
| `order.events` | order | notification | `OrderCreated` | `{orderId, customerId, items[{sku, quantity}], paymentScenario}` |
| | | | `OrderConfirmed` | `{orderId, totalAmount}` |
| | | | `OrderCancelled` | `{orderId, reason}` |
| `inventory.commands` | order | inventory | `ReserveInventory` | `{orderId, items[{sku, quantity}]}` |
| | | | `ReleaseInventory` | `{orderId}` |
| `inventory.events` | inventory | order | `InventoryReserved` | `{orderId, lines[{sku, name, quantity, unitPrice}], totalAmount}` |
| | | | `InventoryReservationFailed` | `{orderId, reason}` |
| | | | `InventoryReleased` | `{orderId}` |
| `payment.commands` | order | payment | `ProcessPayment` | `{orderId, amount, scenario}` |
| | | | `RefundPayment` | `{orderId}` |
| `payment.events` | payment | order | `PaymentCompleted` | `{orderId, paymentId, amount}` |
| | | | `PaymentFailed` | `{orderId, reason}` (청구 전에 환불 요청을 받으면 `reason: "VOIDED"`) |
| | | | `PaymentRefunded` | `{orderId, paymentId}` |

### 공통 엔벨로프

모든 메시지 값은 같은 JSON 엔벨로프로 감쌉니다.

```json
{
  "eventId": "uuid",
  "eventType": "InventoryReserved",
  "occurredAt": "2026-12-18T09:00:00.000Z",
  "source": "inventory-service",
  "correlationId": "<orderId>",
  "causationId": "<이 메시지를 일으킨 eventId 또는 null>",
  "payload": { }
}
```

Kafka 헤더에도 `eventType`, `correlationId`, `source`를 넣어 페이로드를 파싱하지 않고도 라우팅과 추적이 가능하게 했습니다. `causationId`를 따라가면 한 주문 안에서 어떤 메시지가 어떤 메시지를 일으켰는지 인과 사슬을 복원할 수 있습니다.

---

## 사가 흐름

이 시스템의 사가는 **오케스트레이션** 방식입니다. 참여 서비스들이 서로의 이벤트에 반응하는 코레오그래피와 달리, order-service 하나가 다음에 보낼 명령을 결정하고 inventory·payment는 받은 명령에 응답만 합니다. 그래서 흐름 전체가 `saga.ts`의 리듀서 한 곳에 모여 있습니다.

### 1. 성공

```mermaid
sequenceDiagram
    autonumber
    participant C as 클라이언트
    participant O as order-service
    participant I as inventory-service
    participant P as payment-service
    participant N as notification-service

    C->>O: POST /api/orders
    O-->>C: 202 (PENDING)
    O->>I: ReserveInventory
    O-)N: OrderCreated
    I->>O: InventoryReserved (lines, totalAmount)
    Note over O: AWAITING_PAYMENT
    O->>P: ProcessPayment (amount, scenario)
    P->>O: PaymentCompleted (paymentId)
    Note over O: CONFIRMED
    O-)N: OrderConfirmed
    N->>N: 확정 알림 저장
```

### 2. 재고 부족

```mermaid
sequenceDiagram
    autonumber
    participant O as order-service
    participant I as inventory-service
    participant N as notification-service

    O->>I: ReserveInventory
    I->>O: InventoryReservationFailed (reason)
    Note over O: PENDING → CANCELLED<br/>(잡아 둔 자원이 없으므로 보상 불필요)
    O-)N: OrderCancelled
```

### 3. 결제 거절과 보상

```mermaid
sequenceDiagram
    autonumber
    participant O as order-service
    participant I as inventory-service
    participant P as payment-service
    participant N as notification-service

    O->>I: ReserveInventory
    I->>O: InventoryReserved
    O->>P: ProcessPayment
    P->>O: PaymentFailed (INSUFFICIENT_FUNDS / LIMIT_EXCEEDED)
    Note over O: CANCELLING
    O->>I: ReleaseInventory (보상)
    I->>O: InventoryReleased
    Note over O: CANCELLED
    O-)N: OrderCancelled
```

### 4. 타임아웃 뒤 늦게 도착한 결제와 환불

order-service의 타임아웃 스위퍼(`orders.ts`의 `sweepTimeouts`)는 `SWEEP_INTERVAL_MS`(기본 2초)마다 돌면서 `PENDING` 또는 `AWAITING_PAYMENT` 상태로 `SAGA_TIMEOUT_MS`(기본 15초)를 넘긴 주문을 찾아 `Timeout` 이벤트를 적용합니다. 이미 확정된 주문은 자동 취소하지 않습니다. 취소 뒤에 결제 완료가 도착하면 리듀서가 이를 "늦은 결제"로 판단해 환불 명령을 냅니다. 예를 들어 payment-service가 잠시 내려가 있다가 다시 올라온 경우가 여기에 해당합니다.

스위퍼는 오래된 주문을 한 건씩 자기 트랜잭션 안에서 `FOR UPDATE SKIP LOCKED`로 잡아 처리합니다. 그래서 order-service 인스턴스를 여러 개 띄워도 같은 주문을 두 번 타임아웃시키지 않고, 지금 응답이 적용되고 있는 주문은 다음 회차로 넘깁니다.

```mermaid
sequenceDiagram
    autonumber
    participant S as 타임아웃 스위퍼
    participant O as order-service
    participant I as inventory-service
    participant P as payment-service

    O->>I: ReserveInventory
    I->>O: InventoryReserved
    O->>P: ProcessPayment
    Note over P: 처리 지연 (서비스 중단 등)
    S->>O: Timeout (15초 경과)
    Note over O: CANCELLING (cancelReason: Saga timed out)
    O->>I: ReleaseInventory
    I->>O: InventoryReleased
    P->>O: PaymentCompleted (늦게 도착)
    Note over O: 이미 취소 중 → 환불 필요
    O->>P: RefundPayment
    P->>O: PaymentRefunded
    Note over O: 재고·결제 모두 정리됨 → CANCELLED
```

### 5. 독성 메시지와 2단계 타임아웃(보상 재전송)

`POISON` 시나리오에서는 `ProcessPayment`가 `payment.commands.DLT`로 격리되어 payment-service가 영영 응답하지 않습니다. 1차 타임아웃으로 재고는 돌려받지만 결제는 `PENDING`으로 남아 주문이 `CANCELLING`에 머뭅니다. 스위퍼는 이렇게 **보상 중인데 참여자가 응답하지 않는 주문**도 찾아 같은 시간이 더 지나면 `CompensationTimeout`을 적용하고, 리듀서는 아직 `PENDING`인 쪽에 보상 명령(`RefundPayment` 또는 `ReleaseInventory`)을 다시 보냅니다.

payment-service는 청구한 적 없는 주문에 대한 `RefundPayment`를 받으면 결제를 `DECLINED`(사유 `VOIDED`)로 기록하고 `PaymentFailed`로 답합니다. 이 기록 덕분에 나중에 DLT에서 원래 `ProcessPayment`를 재처리해도 저장된 거절 결과만 다시 나가고 취소된 주문에 돈이 청구되지 않습니다.

```mermaid
sequenceDiagram
    autonumber
    participant S as 타임아웃 스위퍼
    participant O as order-service
    participant I as inventory-service
    participant P as payment-service
    participant D as payment.commands.DLT

    O->>I: ReserveInventory
    I->>O: InventoryReserved
    O->>P: ProcessPayment (scenario: POISON)
    P--)D: NonRetryableError → 재시도 없이 격리
    S->>O: Timeout (1차, 15초 경과)
    Note over O: CANCELLING (cancelReason: Saga timed out)
    O->>I: ReleaseInventory
    I->>O: InventoryReleased
    Note over O: 재고 RELEASED, 결제는 여전히 PENDING
    S->>O: CompensationTimeout (2차, 다시 15초 경과)
    O->>P: RefundPayment (보상 재전송)
    Note over P: 결제 기록 없음 → DECLINED / VOIDED 저장
    P->>O: PaymentFailed (reason: VOIDED)
    Note over O: CANCELLED
```

### 주문 상태 머신

주문은 상위 상태(`status`)와 함께 `inventoryStatus`(PENDING/RESERVED/REJECTED/RELEASED), `paymentStatus`(NONE/PENDING/PAID/DECLINED/REFUNDED)를 따로 추적합니다. `CANCELLING`은 **재고가 RESERVED가 아니고 결제가 PENDING/PAID가 아닐 때**, 즉 잡아 둔 자원이 하나도 없을 때 비로소 `CANCELLED`로 넘어갑니다.

```mermaid
stateDiagram-v2
    [*] --> PENDING: 주문 생성
    PENDING --> AWAITING_PAYMENT: InventoryReserved / ProcessPayment
    PENDING --> CANCELLED: InventoryReservationFailed
    PENDING --> CANCELLING: 취소 요청 · Timeout
    AWAITING_PAYMENT --> CONFIRMED: PaymentCompleted
    AWAITING_PAYMENT --> CANCELLING: PaymentFailed · 취소 요청 · Timeout
    CONFIRMED --> CANCELLING: 취소 요청 / RefundPayment + ReleaseInventory
    CANCELLING --> CANCELLING: 늦은 InventoryReserved → Release<br/>늦은 PaymentCompleted → Refund<br/>CompensationTimeout → 보상 명령 재전송
    CANCELLING --> CANCELLED: 재고 반환 + 결제 정리 완료
    CANCELLED --> [*]
    CONFIRMED --> [*]
```

`CANCELLING`에서 재고나 결제가 `PENDING`인 채로 `SAGA_TIMEOUT_MS`가 지나면 스위퍼가 `CompensationTimeout`을 적용합니다. 응답할 참여자가 없으면(둘 다 `PENDING`이 아니면) 이 이벤트는 무시됩니다.

모든 전이는 `saga_log` 테이블에 기록되고 `GET /api/orders/:id` 응답의 이력으로 대시보드에 표시됩니다. 중복이거나 순서가 어긋난 응답은 리듀서가 `ignored`로 처리해 상태를 바꾸지 않습니다.

---

## 신뢰성 설계

| 기법 | 구현 위치 | 설명 |
|---|---|---|
| **트랜잭셔널 아웃박스** | `packages/common/src/outbox.ts` | 상태 변경과 발행할 메시지를 같은 DB 트랜잭션 안에서 `outbox` 테이블에 함께 씁니다(`enqueueOutbox`). 릴레이가 200ms마다 `SELECT … FOR UPDATE SKIP LOCKED LIMIT 100`으로 미발행 행을 가져와 Kafka로 보내고 `published_at`을 기록합니다. 그래서 "DB엔 저장됐는데 이벤트는 안 나간" 상태가 생기지 않습니다. |
| **멱등 컨슈머** | `packages/common/src/consumer.ts` | 메시지마다 트랜잭션을 열고 `processed_events(consumer_group, event_id)`에 `ON CONFLICT DO NOTHING`으로 삽입합니다. 이미 있으면 건너뛰고, 없으면 같은 트랜잭션에서 핸들러를 실행한 뒤 커밋합니다. 처리 기록과 비즈니스 변경이 원자적으로 함께 커밋됩니다. |
| **도메인 수준 멱등성** | 각 서비스 `handlers.ts` | 결제는 `order_id` 기준으로 기존 결과를 다시 내보내고, 재고는 `reservations` 행이 예약/반환 가드 역할을 합니다(예약보다 반환이 먼저 오면 묘비 행을 남겨 늦은 예약을 `ALREADY_RELEASED`로 거절). 알림도 `ON CONFLICT`로 주문당 확정·취소 알림이 한 번만 저장됩니다. 그래서 새 `eventId`로 재처리된 메시지도 안전합니다. |
| **동시 중복 명령 직렬화** | `inventory.ts`, `payment-service/src/handlers.ts` | 같은 주문의 `ReserveInventory`나 `ProcessPayment`가 동시에 두 번 처리되면 둘 다 "아직 없음"을 보고 한쪽이 유니크 제약에 걸려 죽을 수 있습니다. 그래서 주문 ID로 **트랜잭션 수준 advisory lock**(`pg_advisory_xact_lock`)을 먼저 잡습니다. 뒤에 온 쪽은 기다렸다가 앞선 결과를 그대로 다시 내보냅니다. 재고 차감은 SKU 순서로 행을 잠가 교착 상태 없이 초과 판매를 막습니다. |
| **재시도 + 지수 백오프** | `consumer.ts` | 핸들러가 실패하면 롤백한 뒤 지터를 섞은 지수 백오프(기본 `baseDelayMs=200`, `maxRetries=3`)로 다시 시도합니다. 대기 중에는 heartbeat를 보내 리밸런싱을 막습니다. |
| **DLT와 재처리** | `consumer.ts`, `gateway` | `NonRetryableError`, JSON 파싱 실패, 재시도 초과는 `<토픽>.DLT`로 보냅니다. 원본 값과 헤더에 `error`, `originalTopic`, `originalPartition`, `originalOffset`, `failedAt`을 덧붙입니다. 대시보드의 DLT 탭(`POST /api/dlt/:id/replay`)에서 원래 토픽으로 재발행할 수 있습니다. |
| **파티션 순서 보장** | 메시지 키 = `orderId` | 같은 주문의 모든 메시지가 같은 파티션에 들어가므로 주문 단위로 순서가 보장됩니다. 주문끼리는 파티션 3개에 걸쳐 병렬로 처리됩니다. |
| **사가 동시성 제어** | `orders.ts` | 사가 이벤트 적용 시 주문 행을 `FOR UPDATE`로 잠그고 `version`을 올립니다. 타임아웃 스위퍼는 `FOR UPDATE SKIP LOCKED`로 주문을 한 건씩 잡으므로 여러 인스턴스가 서로 막거나 같은 주문을 두 번 처리하지 않습니다. 타임아웃과 실제 응답이 동시에 와도 잠금 아래에서 상태를 다시 확인하므로 한쪽만 반영됩니다. |
| **At-least-once 전달** | 전체 | 아웃박스 릴레이와 컨슈머 모두 "최소 한 번"을 전제로 설계했습니다. 중복은 위의 멱등 처리로 흡수해 결과적으로 정확히 한 번 처리한 것과 같은 효과를 냅니다. |

---

## 결제 시나리오

주문할 때 `paymentScenario`를 고르면 모의 PG(`services/payment-service/src/simulator.ts`)가 그에 맞게 동작합니다.

| 시나리오 | 동작 | 결과 |
|---|---|---|
| `APPROVE` (기본값) | 금액이 **200만 원 이하**이면 승인하고, **초과**하면 `LIMIT_EXCEEDED`로 거절합니다. | 확정, 또는 결제 거절 보상 흐름 |
| `DECLINE` | 항상 `INSUFFICIENT_FUNDS`로 거절합니다. | 재고 반환 후 취소 |
| `FLAKY` | 처음 2번은 일시 장애(`PG timeout`)를 던지고 3번째에 승인합니다. 호출 횟수는 컨슈머 트랜잭션 밖의 `payment_attempts`에 기록돼 롤백돼도 남습니다. | 재시도와 백오프 후 확정 |
| `POISON` | `NonRetryableError`를 던집니다. | 재시도 없이 바로 `payment.commands.DLT`로 이동합니다. 1차 타임아웃에 재고를 반환하고, 2차 타임아웃(`CompensationTimeout`)에 결제를 `VOIDED`로 정리한 뒤 `CANCELLED`로 끝납니다(약 30초). |

금액이 0 이하이거나 숫자가 아니면 시나리오와 관계없이 `INVALID_AMOUNT`로 거절합니다.

> 예: `고성능 노트북`(2,490,000원)을 `APPROVE`로 주문하면 한도 초과로 결제가 거절되고 재고가 반환됩니다. `한정판 기계식 키보드`를 3개 주문하면 재고 부족으로 바로 취소됩니다.

---

## 실행 방법

### 1. Docker Compose로 한 번에 실행 (기본)

```bash
docker compose up --build -d
docker compose ps          # 모든 컨테이너가 healthy가 될 때까지 기다립니다
```

| 주소 | 내용 |
|---|---|
| http://localhost:8080 | 대시보드 + 게이트웨이 API |
| http://localhost:8081 | kafka-ui (토픽, 컨슈머 그룹, 메시지 확인) |
| `localhost:9094` | Kafka 외부 리스너 (호스트에서 접속할 때) |
| `localhost:5432` | PostgreSQL (`app` / `app`) |

Compose는 Kafka(KRaft 모드, `apache/kafka:3.9.1`), PostgreSQL 16, kafka-ui, 4개 서비스, 게이트웨이를 띄웁니다. 서비스 포트(3001~3004)는 Compose 네트워크 안에서만 열려 있고, 밖에서는 게이트웨이(8080)로 접근합니다. 토픽과 DLT는 서비스가 시작될 때 `ensureTopics`로 자동 생성되고, 각 서비스가 시작 시 자기 DB 스키마 마이그레이션을 적용합니다. 서비스용 데이터베이스는 `infra/postgres/init.sql`이 PostgreSQL 첫 기동 때 만듭니다.

종료:

```bash
docker compose down        # 컨테이너 종료 (Kafka 데이터는 컨테이너 안에 있어 함께 사라집니다)
docker compose down -v     # PostgreSQL 볼륨까지 삭제(재고·주문 초기화)
```

### 2. 인프라만 Docker, 서비스는 로컬에서 (개발용)

Kafka와 PostgreSQL만 Compose로 띄우고 서비스는 `tsx watch`로 실행합니다. 호스트에서는 Kafka 외부 리스너 **`localhost:9094`** 로 접속해야 합니다(`.env.example` 참고).

```bash
docker compose up -d kafka postgres
npm install

# 터미널을 나눠 각각 실행
KAFKA_BROKERS=localhost:9094 npm run dev:order
KAFKA_BROKERS=localhost:9094 npm run dev:inventory
KAFKA_BROKERS=localhost:9094 npm run dev:payment
KAFKA_BROKERS=localhost:9094 npm run dev:notification
KAFKA_BROKERS=localhost:9094 npm run dev:gateway
npm run dev:web          # Vite 개발 서버 http://localhost:5173 (/api는 8080으로 프록시)
```

`DATABASE_URL`, `PORT`, 게이트웨이의 `*_URL`은 기본값이 이 구성(`localhost:5432`, 3001~3004, 8080)에 맞춰져 있어 따로 줄 필요가 없습니다.

### 3. Docker 없이 로컬 실행

Docker를 쓸 수 없는 환경에서는 로컬 PostgreSQL과 저장소에 포함된 **개발용 브로커 `dev-kafka`** 로 전체 시스템을 띄울 수 있습니다.

> **주의: `dev-kafka`는 테스트 더블입니다.** Kafka 와이어 프로토콜을 구현한 **인메모리 단일 노드** 브로커로, 오래된(non-flexible) 프로토콜 버전만 광고하고, **영속성·복제·보존 정책·트랜잭션·인증이 없습니다.** 프로세스를 끄면 모든 토픽과 오프셋이 사라집니다. 로컬 개발과 CI 검증용이며 **운영 환경에서 Kafka 대신 쓰면 안 됩니다.**

**① PostgreSQL 준비** (버전 16 권장). `app` 사용자와 서비스별 데이터베이스 4개를 만듭니다.

```bash
psql -U postgres -c "CREATE ROLE app LOGIN PASSWORD 'app' CREATEDB"
psql -U postgres -f infra/postgres/init.sql      # orders, inventory, payments, notifications
```

**② 의존성 설치, 대시보드 빌드**

```bash
npm install
npm run build -w web      # 게이트웨이가 web/dist를 정적으로 서빙합니다 (또는 아래에서 npm run dev:web)
```

**③ 개발용 브로커 실행** (포트 9092)

```bash
npm run dev:kafka
# 선택: DEV_KAFKA_PORT(9092), DEV_KAFKA_HOST(광고 호스트, localhost),
#       DEV_KAFKA_PARTITIONS(3), DEV_KAFKA_LOG(debug|info|warn|silent)
```

**④ 서비스 실행** (터미널을 나눠 각각)

```bash
KAFKA_BROKERS=localhost:9092 DATABASE_URL=postgres://app:app@localhost:5432/orders        PORT=3001 npm run dev:order
KAFKA_BROKERS=localhost:9092 DATABASE_URL=postgres://app:app@localhost:5432/inventory     PORT=3002 npm run dev:inventory
KAFKA_BROKERS=localhost:9092 DATABASE_URL=postgres://app:app@localhost:5432/payments      PORT=3003 npm run dev:payment
KAFKA_BROKERS=localhost:9092 DATABASE_URL=postgres://app:app@localhost:5432/notifications PORT=3004 npm run dev:notification

KAFKA_BROKERS=localhost:9092 PORT=8080 \
  ORDER_URL=http://localhost:3001 INVENTORY_URL=http://localhost:3002 \
  PAYMENT_URL=http://localhost:3003 NOTIFICATION_URL=http://localhost:3004 \
  npm run dev:gateway
```

이제 http://localhost:8080 에서 대시보드를 쓸 수 있습니다. kafka-ui는 이 구성에 포함되지 않으므로 토픽 흐름은 대시보드의 실시간 이벤트 스트림으로 확인합니다.

### 환경 변수

| 변수 | 기본값 | 대상 | 설명 |
|---|---|---|---|
| `KAFKA_BROKERS` | `localhost:9092` | 전체 | 브로커 목록(쉼표 구분). Compose 인프라에 붙을 땐 `localhost:9094` |
| `DATABASE_URL` | `postgres://app:app@localhost:5432/<서비스 DB>` | 4개 서비스 | 서비스별 DB(`orders`, `inventory`, `payments`, `notifications`) |
| `PORT` | 3001 / 3002 / 3003 / 3004 / 8080 | 전체 | HTTP 포트 |
| `ORDER_URL` 등 `*_URL` | `http://localhost:300x` | gateway | 프록시할 서비스 주소(`ORDER_URL`, `INVENTORY_URL`, `PAYMENT_URL`, `NOTIFICATION_URL`) |
| `SAGA_TIMEOUT_MS` | `15000` | order-service | 사가 타임아웃(2차 보상 타임아웃에도 같은 값 사용) |
| `SWEEP_INTERVAL_MS` | `2000` | order-service | 타임아웃 스위퍼 주기 |
| `LOG_LEVEL` | `info` | 전체 | pino 로그 레벨 |

---

## 테스트

| 명령 | 개수 | 필요한 것 | 검증 내용 |
|---|---|---|---|
| `npm run typecheck` | - | 없음 | `tsc --noEmit` (strict) |
| `npm test` | 단위 25 | 없음 | 사가 리듀서(전이, 보상, 늦은 응답, 타임아웃, 중복 무시, 보상 타임아웃), 결제 시뮬레이터 시나리오, 재고 계산, 알림 문구 |
| `npm run test:integration` | 통합 46 | `PG_TEST_URL_BASE` | 실제 PostgreSQL에서 서비스가 등록하는 실제 함수 실행: 스키마 재적용, 아웃박스 원자성·릴레이 순서, 멱등 컨슈머·재시도·DLT 라우팅, 재고 동시성(초과 판매·교착 없음, 중복 예약 직렬화), 결제 동시 중복 처리·`VOIDED`, 스위퍼 `SKIP LOCKED`, 메모리 버스로 돌리는 서비스 간 사가 시나리오 |
| `npm run test:broker` | 5 | 없음 | 실제 kafkajs 2.2.4 클라이언트로 dev-kafka 검증: 토픽 생성, 키·헤더·오프셋 포함 produce/consume(멱등 프로듀서 포함), 그룹 내 파티션 분배, 커밋 오프셋 재개, 미지원 API 처리 |
| `npm run test:e2e` | 라이브 45 | `E2E_PG_URL_BASE` | 서비스를 빌드해 실제 프로세스 5개를 띄우고 Kafka 프로토콜로 통신시킨 뒤, 게이트웨이 HTTP로 대시보드와 똑같이 주문하며 결과를 확인 |
| `npm run test:all` | - | 없음 | typecheck + 단위 + 브로커 테스트 |

**통합 테스트**

```bash
PG_TEST_URL_BASE=postgres://app:app@localhost:5432 npm run test:integration
```

`PG_TEST_URL_BASE`가 없으면 건너뜁니다. 지정한 서버에 `orders`, `inventory`, `payments`, `notifications` 데이터베이스가 있어야 합니다.

> **경고:** 통합 테스트는 이 데이터베이스들의 테이블을 **지우고 다시 만듭니다.** 실제 데이터가 있는 DB가 아니라 테스트 전용 서버나 DB에서 실행하세요. Compose의 PostgreSQL에 대고 돌리면 테스트용 상품(`H-A`, `T-A`, `T-B`, `T-LAST`, `T-PRICEY`)이 카탈로그에 남으니, 끝난 뒤 `docker compose down -v`로 초기화하세요.

**라이브 E2E**

```bash
E2E_PG_URL_BASE=postgres://app:app@localhost:5432 npm run test:e2e
```

기본으로 dev-kafka를 빈 포트에 띄우고 서비스도 빈 포트로 실행합니다. 데이터베이스는 `kos_e2e_orders`처럼 접두사가 붙은 별도 DB를 쓰므로(없으면 생성) 개발용 DB를 건드리지 않습니다. 단, 실행할 때마다 그 E2E DB들의 테이블을 지우고 시작합니다. 확인하는 시나리오는 다음과 같습니다.

| 시나리오 | 확인 내용 |
|---|---|
| `APPROVE` | 202로 접수 → `CONFIRMED`, 금액, 재고 차감, 결제 `APPROVED`, 확정 알림, 사가 로그 |
| `OUT_OF_STOCK` | 한정판 키보드 초과 주문 → `CANCELLED`, 재고 불변, 결제 시도 없음, 취소 알림 |
| `DECLINE` | 결제 거절 → 재고 반환 후 `CANCELLED` |
| `FLAKY` | 일시 장애 두 번 뒤 3번째 시도에서 승인 → `CONFIRMED` |
| `POISON` | `payment.commands.DLT` 격리 → 1차 타임아웃·재고 반환 → `CompensationTimeout` 뒤 `CANCELLED` |
| `USER_CANCEL` | 확정 주문 취소 → 환불·재고 반환, 두 번째 취소는 409 |
| `EVENTS` | 게이트웨이가 사가 전체 이벤트를 수집, 주문당 한 파티션, 헤더(`source`, `correlationId`) |
| `LATE_PAYMENT` | payment-service를 내린 채 주문 → 타임아웃 → 서비스 재시작 → 늦은 결제 자동 환불 |
| `PROCESSES` | 실행 내내 서비스 5개가 죽지 않았는지 |

| E2E 환경 변수 | 설명 |
|---|---|
| `E2E_PG_URL_BASE` | DB 이름을 뺀 PostgreSQL 주소 (기본: `PG_TEST_URL_BASE` 또는 `postgres://app:app@localhost:5432`) |
| `E2E_KAFKA` | dev-kafka 대신 이미 떠 있는 브로커(`host:port`) 사용 |
| `E2E_KAFKA_PORT` | dev-kafka 포트 (기본 0 = 빈 포트) |
| `E2E_FIXED_PORTS=1` | 빈 포트 대신 3001~3004, 8080 사용 |
| `E2E_SKIP_BUILD=1` | `scripts/build.mjs` 빌드 생략 |
| `E2E_DB_PREFIX` | 서비스 DB 이름 접두사 (기본 `kos_e2e_`, 빈 문자열이면 `orders` 등 원래 DB 사용) |
| `E2E_KEEP_DB=1` | 시작 전에 테이블을 지우지 않음 |
| `E2E_LOG_LEVEL`, `E2E_BROKER_LOG` | 서비스 / dev-kafka 로그 레벨 |

서비스 로그는 임시 디렉터리(`kos-e2e-*`)에 남고, 실패하면 마지막 로그 줄을 함께 출력합니다. 실패한 검사가 하나라도 있으면 0이 아닌 코드로 종료합니다.

---

## 프로젝트 구조

```
kafka-order-system/
├── CONTRACT.md                  # 서비스 간 공유 계약(토픽, 엔벨로프, 공통 API)
├── package.json                 # 루트 패키지 (스크립트, 의존성)
├── tsconfig.json
├── vitest.config.ts             # unit / integration 프로젝트
├── docker-compose.yml
├── Dockerfile
├── .env.example
├── infra/postgres/init.sql      # 서비스별 DB 생성
├── scripts/build.mjs            # esbuild로 services/*/dist/main.js 번들
├── packages/
│   └── common/src/
│       ├── topics.ts            # TOPICS, ALL_TOPICS, dltOf()
│       ├── envelope.ts          # Envelope 타입, makeEnvelope()
│       ├── kafka.ts             # createKafka(), ensureTopics()
│       ├── outbox.ts            # enqueueOutbox(), startOutboxRelay()
│       ├── consumer.ts          # 멱등 컨슈머 · 재시도 · DLT
│       ├── db.ts                # createPool(), withTx(), COMMON_SQL
│       ├── errors.ts            # NonRetryableError
│       ├── http.ts              # buildServer() (Fastify + CORS + /health)
│       ├── logger.ts            # pino 로거
│       └── index.ts
├── services/
│   ├── order-service/           # 주문 API · 사가 오케스트레이터 · 타임아웃 스위퍼
│   │   ├── src/main.ts          #   배선만 (라우트, 컨슈머, 릴레이, 스위퍼 타이머)
│   │   ├── src/orders.ts        #   주문 생성·사가 적용·sweepTimeouts·조회
│   │   ├── src/saga.ts          #   순수 리듀서 reduce()
│   │   ├── src/migrations.ts
│   │   └── test/saga.test.ts
│   ├── inventory-service/       # 재고 예약/반환, 상품 시드
│   │   ├── src/{main,handlers,inventory,schema}.ts
│   │   └── test/
│   ├── payment-service/         # 모의 PG
│   │   ├── src/{main,handlers,simulator,schema}.ts
│   │   └── test/
│   ├── notification-service/    # 주문 알림
│   │   ├── src/{main,handlers,messages,schema}.ts
│   │   └── test/
│   └── gateway/src/main.ts      # API 프록시 · SSE · DLT 재처리 · 정적 서빙
├── tools/
│   └── dev-kafka/               # 인메모리 Kafka 프로토콜 테스트 더블 (운영용 아님)
│       ├── src/{main,server,handlers,group-coordinator,log-store,codec,protocol,index}.ts
│       └── test/broker.test.ts  # 실제 kafkajs로 검증
├── tests/
│   ├── integration/             # 실제 PostgreSQL 통합 테스트 (46)
│   │   ├── common.test.ts       #   스키마, 아웃박스, processed_events
│   │   ├── consumer.test.ts     #   재시도, DLT 라우팅, 중복 제거
│   │   ├── inventory.test.ts    #   예약/반환, 동시성
│   │   ├── handlers.test.ts     #   참여 서비스 핸들러 맵
│   │   ├── order-outbox.test.ts #   주문 생성·릴레이·스위퍼
│   │   ├── e2e-saga.test.ts     #   메모리 버스로 돌리는 서비스 간 사가
│   │   └── helpers.ts
│   └── e2e/run.ts               # 라이브 E2E (실제 서비스 프로세스 + Kafka 프로토콜)
├── docs/screenshots/            # README 스크린샷
└── web/                         # React + Vite 대시보드
    └── src/{App,Architecture,api,hooks,main}.tsx, styles.css
```

---

## API

모두 게이트웨이(`http://localhost:8080`) 기준입니다.

| 메서드 | 경로 | 설명 |
|---|---|---|
| `GET` | `/api/products` | 상품과 재고(가용/예약 수량) |
| `GET` | `/api/orders` | 최근 주문 50건 (`?status=CONFIRMED` 등으로 필터) |
| `POST` | `/api/orders` | 주문 생성. `202`와 함께 `PENDING` 상태의 주문을 돌려주며 이후 사가가 비동기로 진행됩니다. |
| `GET` | `/api/orders/:id` | 주문 상세와 사가 전이 이력(`saga_log`) |
| `POST` | `/api/orders/:id/cancel` | 주문 취소. 본문 `{ "reason"?: string }`. 이미 취소된 주문이면 `409`입니다. |
| `GET` | `/api/payments` | 최근 결제 50건(시도 횟수 포함) |
| `GET` | `/api/notifications` | 최근 알림 50건 |
| `GET` | `/api/events/recent` | 게이트웨이가 수집한 최근 이벤트 |
| `GET` | `/api/events/stream` | 실시간 이벤트 SSE 스트림 |
| `GET` | `/api/dlt` | DLT에 쌓인 메시지 목록 |
| `POST` | `/api/dlt/:id/replay` | DLT 메시지를 원래 토픽으로 재발행 |
| `GET` | `/api/health` | 하위 서비스 헬스 체크 종합 |

주문 생성 예시:

```bash
curl -X POST http://localhost:8080/api/orders \
  -H 'Content-Type: application/json' \
  -d '{
        "customerId": "customer-1",
        "items": [{ "sku": "KB-001", "quantity": 1 }, { "sku": "MS-002", "quantity": 2 }],
        "paymentScenario": "FLAKY"
      }'
```

요청 본문은 zod로 검증합니다. `customerId`는 1~100자, `items`는 1~50개, `quantity`는 1~1000 정수, `paymentScenario`는 `APPROVE | DECLINE | FLAKY | POISON` 중 하나(기본 `APPROVE`)입니다. 검증에 실패하면 `400 ValidationError`를 돌려줍니다.

---

## 확장 아이디어

- **Kafka 클라이언트 교체**: `@confluentinc/kafka-javascript`로 옮기고 멱등 프로듀서와 트랜잭션 프로듀서 적용
- **스키마 레지스트리**: 엔벨로프와 페이로드를 Avro/Protobuf/JSON Schema로 등록해 호환성 검사
- **CDC 기반 아웃박스**: 폴링 릴레이 대신 Debezium으로 `outbox` 테이블 변경을 스트리밍
- **관측성**: OpenTelemetry로 `correlationId`와 `causationId`를 트레이스로 잇고 Prometheus 지표(컨슈머 랙, DLT 건수, 사가 소요 시간) 수집
- **DLT 재처리 상태 영속화**: 지금은 게이트웨이 메모리에 있는 재처리 기록을 DB로 옮기고, 일괄 재처리와 재시도 정책 추가
- **코레오그래피 비교**: 같은 흐름을 오케스트레이터 없이 이벤트 반응만으로 구현해 장단점 비교
- **배송 서비스 추가**: `OrderConfirmed` 이후 배송 사가로 확장
- **부하 테스트**: k6 등으로 주문을 대량 생성해 파티션 수와 컨슈머 수에 따른 처리량 측정

## 검증 현황

| 구분 | 내용 | 결과 |
|---|---|---|
| 타입 검사 | `npm run typecheck` | 통과 |
| 단위 테스트 | 사가 상태 머신, 결제 시뮬레이터, 재고, 알림 문구 (`npm test`) | 25개 통과 |
| 통합 테스트 | 실제 PostgreSQL 16 대상 (`npm run test:integration`) | 46개 통과 |
| 브로커 테스트 | 실제 kafkajs 클라이언트 대 dev-kafka (`npm run test:broker`) | 5개 통과 |
| 라이브 E2E | 실제 서비스 프로세스 5개가 Kafka 와이어 프로토콜로 dev-kafka와 통신하고 실제 PostgreSQL에 저장 (`npm run test:e2e`) | 45/45 통과 |
| 대시보드 | 실제 데이터를 띄운 상태로 헤드리스 Chromium에서 데스크톱·모바일 폭 확인(위 스크린샷), 콘솔 오류 없음 | 확인 |
| Compose 설정 | `docker compose config` | 유효 |
| Docker 실행 (2026-12-19, macOS) | `docker compose up --build`: kafka, postgres, kafka-ui, 서비스 4개, gateway 모두 `healthy`. 아래 점검표의 대시보드 시나리오 7개, 결제 서비스를 멈췄다 켠 늦은 결제 환불, 중복 메시지, DLT 재처리, 동시 주문 105건(재고 초과 판매 없음) | 확인 |
| 실제 Kafka 라이브 E2E (같은 날) | Compose의 Apache Kafka 3.9.1에 붙여 `E2E_KAFKA=… npm run test:e2e` | 45/45 통과 |

라이브 E2E(dev-kafka)는 실제 서비스 코드와 kafkajs, 실제 TCP 통신을 그대로 쓰지만 브로커는 테스트 더블입니다. 2026-12-19에 실제 Apache Kafka 3.9.1로도 같은 45개가 통과했습니다. 복제, 압축처럼 단일 브로커 구성에서 드러나지 않는 동작은 여전히 확인하지 않았습니다.

### 직접 확인하는 방법

Docker와 Node.js 22가 있는 환경에서 다음 순서로 확인합니다.

- [ ] **이미지 빌드와 기동**: `docker compose up --build -d`
- [ ] **헬스 체크**: `docker compose ps`에서 kafka, postgres, 4개 서비스, gateway가 모두 `healthy`인지 확인
- [ ] **대시보드**: http://localhost:8080 을 열고 시나리오마다 주문을 하나씩 넣어 결과 확인
  - `APPROVE` → 주문 확정
  - `한정판 기계식 키보드` 3개 → 재고 부족으로 즉시 취소
  - `고성능 노트북` + `APPROVE` → 한도 초과, 재고 반환 후 취소
  - `DECLINE` → 재고 반환 후 취소
  - `FLAKY` → 재시도 뒤 확정 (결제 내역 탭에서 시도 3회)
  - `POISON` → DLT 탭에 격리, 약 30초 뒤 취소
  - 확정된 주문을 상세 화면에서 취소 → 환불, 재고 반환
- [ ] **kafka-ui**: http://localhost:8081 에서 `order.events`, `inventory.*`, `payment.*`, `*.DLT` 토픽과 서비스 컨슈머 그룹 4개 확인 (gateway는 시작할 때마다 `gateway-monitor-*`, `gateway-monitor-dlt-*` 그룹을 새로 만들므로 그 수만큼 더 보입니다)
- [ ] **실제 브로커로 라이브 E2E 45개 실행**: E2E 서비스가 Compose 서비스와 같은 컨슈머 그룹 이름을 쓰므로, 앱 컨테이너를 먼저 멈추고 Kafka와 PostgreSQL만 남긴 채 실행합니다. `E2E_KAFKA`를 주면 dev-kafka를 띄우지 않고 그 브로커에 붙습니다. DB는 `kos_e2e_*`를 따로 만들어 쓰므로 Compose 데이터는 건드리지 않습니다.

  ```bash
  npm install
  docker compose stop order-service inventory-service payment-service notification-service gateway
  E2E_KAFKA=localhost:9094 E2E_PG_URL_BASE=postgres://app:app@localhost:5432 npm run test:e2e
  docker compose start order-service inventory-service payment-service notification-service gateway
  ```
