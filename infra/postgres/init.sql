-- Schema v0 for the flash-sale project. Runs once on first `docker compose up`
-- (re-run with `make reset`). Column names are placeholders until the contracts
-- in docs/contracts/ are finalised in week 1.

-- Orders written by the Worker after consuming OrderReserved.
CREATE TABLE IF NOT EXISTS orders (
    order_id        UUID PRIMARY KEY,
    user_id         TEXT        NOT NULL,
    sku_id          TEXT        NOT NULL,
    quantity        INTEGER     NOT NULL CHECK (quantity > 0),
    status          TEXT        NOT NULL,          -- see docs/contracts/order-states.md
    idempotency_key TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS orders_user_id_idx ON orders (user_id);
CREATE INDEX IF NOT EXISTS orders_sku_id_idx  ON orders (sku_id);

-- Idempotency records kept by Order API (owner: A).
CREATE TABLE IF NOT EXISTS idempotency_keys (
    idempotency_key TEXT PRIMARY KEY,
    order_id        UUID,
    status          TEXT        NOT NULL,          -- in_progress | completed | failed
    response_code   INTEGER,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Messages already consumed by the Worker (owner: C). Dedup for at-least-once delivery.
CREATE TABLE IF NOT EXISTS processed_messages (
    message_id      TEXT PRIMARY KEY,
    order_id        UUID,
    processed_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- DB-side inventory, only used by the "DB row lock" / "optimistic lock" strategies
-- in the stock-deduction experiment (owner: B). Redis is the primary store.
CREATE TABLE IF NOT EXISTS inventory (
    sku_id          TEXT PRIMARY KEY,
    stock           INTEGER     NOT NULL CHECK (stock >= 0),
    version         INTEGER     NOT NULL DEFAULT 0,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
