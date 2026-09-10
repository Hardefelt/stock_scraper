-- Supabase / PostgreSQL schema for e-commerce stock monitoring.
-- Run this in the Supabase SQL Editor before the first scraper run.
-- If tables already exist, run the ALTER TABLE block at the bottom.

-- Current stock snapshot per SKU (one row per product).
CREATE TABLE IF NOT EXISTS product_stock_current (
    sku                   VARCHAR PRIMARY KEY,
    store_name            VARCHAR NOT NULL,
    url                   TEXT NOT NULL,
    stock_level           INTEGER NOT NULL,
    price_after_discount  NUMERIC,
    last_checked          TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

-- Historical stock/price changes (delta: written when stock or price changes).
CREATE TABLE IF NOT EXISTS product_stock_history (
    id                    BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    sku                   VARCHAR NOT NULL REFERENCES product_stock_current (sku) ON DELETE CASCADE,
    stock_level           INTEGER NOT NULL,
    price_after_discount  NUMERIC,
    changed_at            TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

-- Speeds up per-SKU history lookups ordered by time.
CREATE INDEX IF NOT EXISTS idx_product_stock_history_sku_changed_at
    ON product_stock_history (sku, changed_at DESC);

-- --- Migration for existing projects (safe to re-run) -----------------------
ALTER TABLE product_stock_current
    ADD COLUMN IF NOT EXISTS price_after_discount NUMERIC;

ALTER TABLE product_stock_history
    ADD COLUMN IF NOT EXISTS price_after_discount NUMERIC;

-- Bulk upsert RPC (delta history in one round-trip). See migrate_upsert_stock_batch.sql.
-- Recreate via: supabase db query --linked -f migrate_upsert_stock_batch.sql
