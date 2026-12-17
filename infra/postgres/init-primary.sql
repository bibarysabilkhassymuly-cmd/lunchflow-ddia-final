-- LunchFlow Final Exam Database Schema (PostgreSQL 16)
-- Demonstrates: Relational + JSONB models, Declarative HASH Partitioning,
-- GIN + Partial + B-Tree Indexes, Transactional Outbox, Idempotency, Fencing & DLQ.

DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'replicator') THEN
    CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD 'replicator_secret';
  END IF;
END
$$;

-- 1. Menu Inventory (Concurrently locked via SELECT ... FOR UPDATE + Optimistic version)
CREATE TABLE IF NOT EXISTS menu_inventory (
  meal_name TEXT PRIMARY KEY,
  unit_price NUMERIC(12, 2) NOT NULL,
  stock_qty INT NOT NULL CHECK (stock_qty >= 0),
  version BIGINT NOT NULL DEFAULT 1,
  metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_menu_metadata_gin ON menu_inventory USING GIN (metadata);

INSERT INTO menu_inventory (meal_name, unit_price, stock_qty, version, metadata)
VALUES
  ('Plov Combo', 2500.00, 500, 1, '{"category":"main","halal":true,"prep_sec":1}'),
  ('Chicken Bento', 2200.00, 500, 1, '{"category":"main","halal":true,"prep_sec":1}'),
  ('Vegan Bowl', 2100.00, 300, 1, '{"category":"vegan","halal":true,"prep_sec":1}'),
  ('Pasta Alfredo', 2400.00, 400, 1, '{"category":"pasta","halal":false,"prep_sec":1}'),
  ('TEST_KITCHEN_FAIL', 1500.00, 100, 1, '{"category":"test","triggers_saga_compensation":true}')
ON CONFLICT (meal_name) DO NOTHING;

-- 2. Orders (Declarative HASH Partitioning by customer_name into 4 physical partitions)
CREATE TABLE IF NOT EXISTS orders (
  order_id UUID NOT NULL,
  customer_name TEXT NOT NULL,
  event_name TEXT NOT NULL,
  meal TEXT NOT NULL,
  quantity INT NOT NULL CHECK (quantity > 0),
  unit_price NUMERIC(12, 2) NOT NULL,
  total NUMERIC(12, 2) NOT NULL,
  payment_method TEXT NOT NULL,
  status TEXT NOT NULL,
  shard_id INT NOT NULL DEFAULT 0,
  lamport_clock BIGINT NOT NULL DEFAULT 0,
  fencing_token BIGINT NOT NULL DEFAULT 0,
  metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (order_id, customer_name)
) PARTITION BY HASH (customer_name);

CREATE TABLE IF NOT EXISTS orders_p0 PARTITION OF orders FOR VALUES WITH (MODULUS 4, REMAINDER 0);
CREATE TABLE IF NOT EXISTS orders_p1 PARTITION OF orders FOR VALUES WITH (MODULUS 4, REMAINDER 1);
CREATE TABLE IF NOT EXISTS orders_p2 PARTITION OF orders FOR VALUES WITH (MODULUS 4, REMAINDER 2);
CREATE TABLE IF NOT EXISTS orders_p3 PARTITION OF orders FOR VALUES WITH (MODULUS 4, REMAINDER 3);

CREATE INDEX IF NOT EXISTS idx_orders_created_at ON orders (created_at DESC);
CREATE INDEX IF NOT EXISTS idx_orders_order_id ON orders (order_id);
CREATE INDEX IF NOT EXISTS idx_orders_metadata_gin ON orders USING GIN (metadata);

-- 3. Payments (Fencing token protected + Refund compensation support)
CREATE TABLE IF NOT EXISTS payments (
  payment_id UUID PRIMARY KEY,
  order_id UUID NOT NULL UNIQUE,
  amount NUMERIC(12, 2) NOT NULL,
  payment_method TEXT NOT NULL,
  status TEXT NOT NULL,
  fencing_token BIGINT NOT NULL DEFAULT 0,
  lamport_clock BIGINT NOT NULL DEFAULT 0,
  processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 4. Kitchen Tickets
CREATE TABLE IF NOT EXISTS kitchen_tickets (
  ticket_id UUID PRIMARY KEY,
  order_id UUID NOT NULL UNIQUE,
  event_name TEXT NOT NULL,
  meal TEXT NOT NULL,
  quantity INT NOT NULL,
  status TEXT NOT NULL,
  fencing_token BIGINT NOT NULL DEFAULT 0,
  lamport_clock BIGINT NOT NULL DEFAULT 0,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  ready_at TIMESTAMPTZ
);

-- 5. Notifications
CREATE TABLE IF NOT EXISTS notifications (
  notification_id UUID PRIMARY KEY,
  order_id UUID NOT NULL,
  event_type TEXT NOT NULL,
  message TEXT NOT NULL,
  lamport_clock BIGINT NOT NULL DEFAULT 0,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_notifications_created ON notifications (created_at DESC);

-- 6. Idempotency Keys (Prevents duplicate orders on client retries)
CREATE TABLE IF NOT EXISTS idempotency_keys (
  key TEXT PRIMARY KEY,
  request_hash TEXT NOT NULL,
  order_id UUID NOT NULL,
  status_code INT NOT NULL,
  response_body JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 7. Transactional Outbox (Eliminates Dual-Write / EVENT_PUBLISH_FAILED)
CREATE TABLE IF NOT EXISTS outbox_events (
  id UUID PRIMARY KEY,
  aggregate_id UUID NOT NULL,
  partition_key TEXT NOT NULL,
  topic TEXT NOT NULL,
  event_type TEXT NOT NULL,
  payload BYTEA NOT NULL,
  payload_json JSONB NOT NULL,
  status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'PUBLISHED')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  published_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_outbox_pending ON outbox_events (created_at ASC) WHERE status = 'PENDING';

-- 8. Idempotent Consumer Deduplication
CREATE TABLE IF NOT EXISTS processed_events (
  event_id UUID NOT NULL,
  consumer_group TEXT NOT NULL,
  order_id UUID NOT NULL,
  processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (event_id, consumer_group)
);

-- 9. Dead Letter Queue (Inspection + 1-Click Replay)
CREATE TABLE IF NOT EXISTS dead_letter_events (
  id UUID PRIMARY KEY,
  event_id UUID NOT NULL,
  source_topic TEXT NOT NULL,
  consumer_group TEXT NOT NULL,
  order_id UUID,
  event_type TEXT NOT NULL,
  error_message TEXT NOT NULL,
  retry_count INT NOT NULL DEFAULT 0,
  raw_payload BYTEA NOT NULL,
  payload_json JSONB,
  replayed BOOLEAN NOT NULL DEFAULT FALSE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  replayed_at TIMESTAMPTZ
);
