# Shared contract (all modules must follow exactly)

Stack: Node 22 (Docker image; package.json `engines` allows >=20), TypeScript (ESM, "type":"module"), kafkajs 2.2.4, fastify 5, pg, pino, zod 3. Single root package.json (already present). Import paths inside a package use relative imports with `.js` suffix. Services import common via relative path `../../../packages/common/src/index.js`.
Root tsconfig.json: target ES2022, module NodeNext, moduleResolution NodeNext, strict, skipLibCheck.

## Env vars
KAFKA_BROKERS (default "localhost:9092"), DATABASE_URL (per service, e.g. postgres://app:app@localhost:5432/orders), PORT, LOG_LEVEL.
Ports: order 3001, inventory 3002, payment 3003, notification 3004, gateway 8080. Databases: orders, inventory, payments, notifications (user app/app).

## Topics (3 partitions each, key = orderId). DLT topic = `${topic}.DLT`
order.events, inventory.commands, inventory.events, payment.commands, payment.events

## Envelope (JSON value)
{ eventId: uuid, eventType: string, occurredAt: ISO string, source: service name, correlationId: orderId, causationId: eventId|null, payload: object }
Headers: eventType, correlationId, source.

## Event types & payloads
order.events:      OrderCreated {orderId, customerId, items:[{sku, quantity}], paymentScenario}
                   OrderConfirmed {orderId, totalAmount}
                   OrderCancelled {orderId, reason}
inventory.commands: ReserveInventory {orderId, items:[{sku,quantity}]}
                    ReleaseInventory {orderId}
inventory.events:   InventoryReserved {orderId, lines:[{sku,name,quantity,unitPrice}], totalAmount}
                    InventoryReservationFailed {orderId, reason}
                    InventoryReleased {orderId}
payment.commands:   ProcessPayment {orderId, amount, scenario}   scenario: APPROVE | DECLINE | FLAKY | POISON
                    RefundPayment {orderId}
payment.events:     PaymentCompleted {orderId, paymentId, amount}
                    PaymentFailed {orderId, reason}
                    PaymentRefunded {orderId, paymentId}

## packages/common/src/index.ts exports (exact names)
- TOPICS (const object: ORDER_EVENTS='order.events', INVENTORY_COMMANDS, INVENTORY_EVENTS, PAYMENT_COMMANDS, PAYMENT_EVENTS), ALL_TOPICS: string[], dltOf(topic): string
- type Envelope<T = any>; function makeEnvelope(eventType, payload, {source, correlationId, causationId?}): Envelope
- createLogger(name): pino Logger
- createPool(url?): pg.Pool ; withTx<T>(pool, fn:(client: pg.PoolClient)=>Promise<T>): Promise<T> ; runMigrations(pool, sql: string)  (just executes sql, use CREATE ... IF NOT EXISTS)
- COMMON_SQL: string  -> creates tables `outbox(id bigserial pk, event_id uuid unique, topic text, msg_key text, payload jsonb, created_at timestamptz default now(), published_at timestamptz)` and `processed_events(consumer_group text, event_id uuid, processed_at timestamptz default now(), primary key(consumer_group,event_id))`
- createKafka(clientId): Kafka ; ensureTopics(kafka): creates ALL_TOPICS and their DLTs (3 partitions) ignoring already-exists
- enqueueOutbox(client: PoolClient, topic: string, envelope: Envelope): Promise<void>  (insert into outbox in caller's tx; key = envelope.correlationId)
- startOutboxRelay({pool, kafka, logger, intervalMs=200}): {stop(): Promise<void>}  (SELECT ... FOR UPDATE SKIP LOCKED LIMIT 100, send, mark published_at)
- class NonRetryableError extends Error
- startConsumer({kafka, pool, logger, groupId, topics: string[], handlers: Record<eventType, (env: Envelope, client: PoolClient)=>Promise<void>>, maxRetries=3, baseDelayMs=200}): Promise<{stop()}>
  Behaviour: parse JSON (invalid -> DLT). Unknown eventType -> skip. Per message: BEGIN; insert processed_events ON CONFLICT DO NOTHING; if conflict -> COMMIT & skip (idempotent); run handler in same tx; COMMIT. On error ROLLBACK; NonRetryableError or attempts>maxRetries -> produce to dltOf(topic) with original value and headers + error, originalTopic, originalPartition, originalOffset, failedAt; else exponential backoff with jitter (call heartbeat). 
- buildServer(name): fastify instance with GET /health -> {status:'ok', service:name}, cors enabled.
