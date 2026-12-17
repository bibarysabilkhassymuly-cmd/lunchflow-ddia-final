# LunchFlow Final — Шпаргалка для защиты проекта

Этот файл — твоя точная карта по **твоему же Python-проекту**, чтобы уверенно показать всё за 5 минут и легко ответить на вопросы по коду.

---

## 1. Где в коде что находится (5 главных мест)

1. **Схема БД, HASH-партиции и индексы:** [infra/postgres/init-primary.sql](file:///C:/Users/BIBARYS2006/.gemini/antigravity/scratch/lunchflow-final/infra/postgres/init-primary.sql)
   - `menu_inventory`: `JSONB metadata` + GIN-индекс `idx_menu_metadata_gin`, колонка `version` для optimistic locking.
   - `orders`: `PARTITION BY HASH (customer_name)` → 4 таблицы `orders_p0..orders_p3`.
   - `outbox_events`: `payload BYTEA` (бинарный Protobuf) + частичный индекс `idx_outbox_pending WHERE status = 'PENDING'`.
   - `idempotency_keys`, `processed_events`, `dead_letter_events`.

2. **ACID-транзакция, Idempotency-Key и Outbox:** [services/order/main.py](file:///C:/Users/BIBARYS2006/.gemini/antigravity/scratch/lunchflow-final/services/order/main.py) (функция `create_order`)
   - Сначала проверяет `idempotency_keys ... FOR UPDATE` (повторный клик возвращает кэшированный заказ).
   - Блокирует `menu_inventory` через `SELECT ... FOR UPDATE` + проверяет `version`.
   - Пишет заказ в `orders` и Protobuf-событие в `outbox_events` в **одном коммите** (убрали старый баг `EVENT_PUBLISH_FAILED` / dual-write!).

3. **Outbox Producer, Replication, Fencing и DLQ:**
   - [shared/kafka_producer.py](file:///C:/Users/BIBARYS2006/.gemini/antigravity/scratch/lunchflow-final/shared/kafka_producer.py) — Kafka Producer (`enable.idempotence=True`, `acks='all'`) и Outbox Relay (`FOR UPDATE SKIP LOCKED`).
   - [shared/kafka_consumer.py](file:///C:/Users/BIBARYS2006/.gemini/antigravity/scratch/lunchflow-final/shared/kafka_consumer.py) — Kafka Consumer, `processed_events`, ретраи и отправка в `orders.dlq` + `dead_letter_events`.
   - [shared/db.py](file:///C:/Users/BIBARYS2006/.gemini/antigravity/scratch/lunchflow-final/shared/db.py) — `query_replica` (чтение с `pg-replica` + проверка LSN при `read_your_own_writes=True`) и `with_transaction`.
   - [shared/redis_locks.py](file:///C:/Users/BIBARYS2006/.gemini/antigravity/scratch/lunchflow-final/shared/redis_locks.py) — Redis lock (`SET NX PX`) + монотонный `fencing_token`.

4. **Консьюмеры по сервисам и Saga-компенсация:**
   - [services/order/consumer.py](file:///C:/Users/BIBARYS2006/.gemini/antigravity/scratch/lunchflow-final/services/order/consumer.py) — обновляет статус заказа по событиям оплаты и кухни.
   - [services/kitchen/consumer.py](file:///C:/Users/BIBARYS2006/.gemini/antigravity/scratch/lunchflow-final/services/kitchen/consumer.py) — если `meal == "TEST_KITCHEN_FAIL"`, отправляет `KitchenRejected`.
   - [services/payment/consumer.py](file:///C:/Users/BIBARYS2006/.gemini/antigravity/scratch/lunchflow-final/services/payment/consumer.py) — оплачивает `OrderCreated`, а при `KitchenRejected` ставит `REFUNDED` (с проверкой `WHERE fencing_token < %s`), возвращает `stock_qty` и шлёт `PaymentRefunded`.
   - [services/notification/consumer.py](file:///C:/Users/BIBARYS2006/.gemini/antigravity/scratch/lunchflow-final/services/notification/consumer.py) — сохраняет уведомления с `LamportClock`.

5. **Protobuf и алгоритмы:**
   - [proto/lunchflow.proto](file:///C:/Users/BIBARYS2006/.gemini/antigravity/scratch/lunchflow-final/proto/lunchflow.proto) + [shared/proto_codec.py](file:///C:/Users/BIBARYS2006/.gemini/antigravity/scratch/lunchflow-final/shared/proto_codec.py)
   - [shared/patterns.py](file:///C:/Users/BIBARYS2006/.gemini/antigravity/scratch/lunchflow-final/shared/patterns.py): `LamportClock`, `ConsistentHashRing`, `CircuitBreaker`, `retry_with_backoff`.

---

## 2. Как показать проект за 5 минут (на http://localhost:18001)

1. **Вкладка 1 (Orders, Menu & Saga):**
   - Нажми **Send New Order** (`Plov Combo`) → статус `WAITING_FOR_PAYMENT` → `CONFIRMED` → `READY`, уменьшается `stock_qty` и растёт `version`.
   - Нажми **Replay Same Idempotency-Key** → заказ повторно не создаётся (`idempotent_replay: true`), остатки не списываются!
   - Выбери `TEST_KITCHEN_FAIL` и отправь заказ → покажи **Saga-откат**: оплата прошла, кухня отклонила, `payment-service` вернул деньги, статус заказа стал **`COMPENSATED`**.
   - Включи **Read-Your-Own-Writes (LSN Check)** и отфильтруй меню по `JSONB halal=true`.
2. **Вкладка 2 (Replication, Partitions & Protobuf):**
   - Покажи `pg_stat_replication` (LSN и `lag_bytes`), `ConsistentHashRing` (64 vnodes), байты **JSON vs Protobuf**, 4 партиции `orders_p0..p3` и живой `EXPLAIN (ANALYZE, BUFFERS)`.
3. **Вкладка 3 (Fencing, Circuit Breaker & DLQ):**
   - Нажми **Simulate Stale vs Fresh Write** (Fencing Token: старый токен отклоняется, новый проходит).
   - Нажми **Inject 1 Poison Order → Route to DLQ**, затем **Replay** в таблице DLQ.
   - Нажми **Trip Payment Outage** и 3 раза **Ping Payment via Circuit Breaker** → `CLOSED` → `OPEN`. (Потом нажми **Restore Payment**).
4. **Вкладка 4 (Load Test & Architecture):**
   - Нажми **Run Load Test** (50 заказов, 10 потоков) → покажи RPS и p50/p95/p99.
