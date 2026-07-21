-- Add customer-facing sale price (after discount) to current + history tables.
ALTER TABLE product_stock_current
    ADD COLUMN IF NOT EXISTS price_after_discount NUMERIC;

ALTER TABLE product_stock_history
    ADD COLUMN IF NOT EXISTS price_after_discount NUMERIC;
