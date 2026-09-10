-- Bulk upsert with delta history in a single DB round-trip.
-- Call via: supabase.rpc("upsert_stock_batch", {"items": [...]})

CREATE OR REPLACE FUNCTION public.upsert_stock_batch(items jsonb)
RETURNS jsonb
LANGUAGE plpgsql
AS $$
DECLARE
    item jsonb;
    v_sku text;
    v_store_name text;
    v_url text;
    v_stock integer;
    v_price numeric;
    v_checked timestamptz;
    old_stock integer;
    old_price numeric;
    upserted_count integer := 0;
    history_count integer := 0;
BEGIN
    IF items IS NULL OR jsonb_typeof(items) <> 'array' THEN
        RAISE EXCEPTION 'items must be a JSON array';
    END IF;

    FOR item IN SELECT value FROM jsonb_array_elements(items)
    LOOP
        v_sku := item->>'sku';
        v_store_name := item->>'store_name';
        v_url := item->>'url';
        v_stock := (item->>'stock_level')::integer;
        v_price := NULLIF(item->>'price_after_discount', '')::numeric;
        v_checked := COALESCE(
            NULLIF(item->>'last_checked', '')::timestamptz,
            NOW()
        );

        IF v_sku IS NULL OR v_store_name IS NULL OR v_url IS NULL OR v_stock IS NULL THEN
            CONTINUE;
        END IF;

        SELECT stock_level, price_after_discount
          INTO old_stock, old_price
          FROM product_stock_current
         WHERE sku = v_sku;

        INSERT INTO product_stock_current AS c (
            sku,
            store_name,
            url,
            stock_level,
            price_after_discount,
            last_checked
        )
        VALUES (
            v_sku,
            v_store_name,
            v_url,
            v_stock,
            v_price,
            v_checked
        )
        ON CONFLICT (sku) DO UPDATE SET
            store_name = EXCLUDED.store_name,
            url = EXCLUDED.url,
            stock_level = EXCLUDED.stock_level,
            price_after_discount = EXCLUDED.price_after_discount,
            last_checked = EXCLUDED.last_checked;

        upserted_count := upserted_count + 1;

        IF old_stock IS NULL
           OR old_stock IS DISTINCT FROM v_stock
           OR old_price IS DISTINCT FROM v_price THEN
            INSERT INTO product_stock_history (
                sku,
                stock_level,
                price_after_discount
            )
            VALUES (
                v_sku,
                v_stock,
                v_price
            );
            history_count := history_count + 1;
        END IF;
    END LOOP;

    RETURN jsonb_build_object(
        'upserted', upserted_count,
        'history_written', history_count
    );
END;
$$;

-- Allow anon/authenticated clients to call the function (service role always can).
GRANT EXECUTE ON FUNCTION public.upsert_stock_batch(jsonb) TO anon, authenticated, service_role;
