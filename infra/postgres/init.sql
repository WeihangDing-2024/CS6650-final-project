-- Postgres schema for the flash-sale project. Runs once on first `docker compose up`
-- (re-run with `make reset`). Design and reasons: design_docs/postgres-schema.md

-- Confirmed orders, one row per order. Written only by the Worker after it consumes
-- an OrderReserved message (design_docs/mq-contract.md). Order state lives in Redis.
CREATE TABLE IF NOT EXISTS orders (
    order_id    UUID        PRIMARY KEY,            -- Worker dedups on this: INSERT ... ON CONFLICT (order_id) DO NOTHING
    user_id     TEXT        NOT NULL,
    sku_id      TEXT        NOT NULL,
    reserved_at TIMESTAMPTZ NOT NULL,               -- when Inventory deducted the stock (from the message)
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(), -- when the Worker wrote the row
    CONSTRAINT orders_one_per_user_per_sku UNIQUE (user_id, sku_id)
);

-- Starting stock per sku, written by scripts/seed.py. Never changed during a run.
-- Stock implied by Postgres = initial_stock - number of orders for that sku.
CREATE TABLE IF NOT EXISTS stock_baseline (
    sku_id        TEXT        PRIMARY KEY,
    initial_stock INTEGER     NOT NULL CHECK (initial_stock >= 0),
    seeded_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- DB-side inventory, only used by the "DB row lock" / "optimistic lock" strategies
-- in the stock-deduction experiment (owner: B). Redis is the primary store.
CREATE TABLE IF NOT EXISTS inventory (
    sku_id          TEXT PRIMARY KEY,
    stock           INTEGER     NOT NULL CHECK (stock >= 0),
    version         INTEGER     NOT NULL DEFAULT 0,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
