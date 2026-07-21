"""
Database layer for stock monitoring with delta storage.

Uses the supabase-python client. History rows are written when a SKU is new,
or when stock_level or price_after_discount has changed.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

from dotenv import load_dotenv
from supabase import Client, create_client

load_dotenv()

logger = logging.getLogger(__name__)

_client: Client | None = None
_schema_checked: bool = False

MISSING_PRICE_COLUMN_SQL = """
ALTER TABLE product_stock_current
    ADD COLUMN IF NOT EXISTS price_after_discount NUMERIC;

ALTER TABLE product_stock_history
    ADD COLUMN IF NOT EXISTS price_after_discount NUMERIC;
""".strip()


def get_supabase_client() -> Client:
    """Return a shared Supabase client, creating it on first use."""
    global _client
    if _client is not None:
        return _client

    url = os.environ.get("SUPABASE_URL")
    key = os.environ.get("SUPABASE_KEY")
    if not url or not key:
        raise RuntimeError(
            "Missing SUPABASE_URL or SUPABASE_KEY. "
            "Set them in the environment or in a .env file."
        )

    _client = create_client(url, key)
    return _client


def ensure_schema() -> None:
    """
    Fail fast if price_after_discount is missing on either table.

    Avoids a flood of per-SKU API errors when the migration has not been applied.
    """
    global _schema_checked
    if _schema_checked:
        return

    client = get_supabase_client()
    try:
        client.table("product_stock_current").select(
            "sku,price_after_discount"
        ).limit(1).execute()
        client.table("product_stock_history").select(
            "id,price_after_discount"
        ).limit(1).execute()
    except Exception as exc:
        message = str(exc)
        if "price_after_discount" in message and (
            "does not exist" in message or "42703" in message
        ):
            raise RuntimeError(
                "Database saknar kolumnen price_after_discount. "
                "Kör migrate_price_columns.sql i Supabase SQL Editor "
                "(eller: supabase db query --linked -f migrate_price_columns.sql):\n"
                f"{MISSING_PRICE_COLUMN_SQL}"
            ) from exc
        raise

    _schema_checked = True


def _to_decimal(value: object) -> Decimal | None:
    """Normalize price values for storage/comparison; None stays None."""
    if value is None:
        return None
    try:
        return Decimal(str(value)).quantize(Decimal("0.01"))
    except (InvalidOperation, ValueError, TypeError):
        return None


def _prices_differ(old: Decimal | None, new: Decimal | None) -> bool:
    if old is None and new is None:
        return False
    if old is None or new is None:
        return True
    return old != new


def upsert_stock(
    sku: str,
    store_name: str,
    url: str,
    new_stock: int,
    price_after_discount: float | int | Decimal | None = None,
) -> None:
    """
    Upsert current stock/price and append history only on change.

    1. Read current stock_level and price_after_discount for the SKU (if any).
    2. Always upsert product_stock_current (FK-safe ordering).
    3. If the row was missing OR stock/price changed, insert into history
       (including price_after_discount so each history row records the
       customer-facing sale price at that time).
    """
    ensure_schema()
    client = get_supabase_client()
    now_iso = datetime.now(timezone.utc).isoformat()
    new_price = _to_decimal(price_after_discount)
    new_price_value: float | None = float(new_price) if new_price is not None else None

    # Fetch existing snapshot (empty list if the SKU has never been seen).
    # Avoid maybe_single(): some supabase-py versions return None when 0 rows.
    response = (
        client.table("product_stock_current")
        .select("stock_level,price_after_discount")
        .eq("sku", sku)
        .limit(1)
        .execute()
    )
    rows = response.data or []
    existing = rows[0] if rows else None

    old_stock: int | None = None
    old_price: Decimal | None = None
    if isinstance(existing, dict):
        raw_stock = existing.get("stock_level")
        if raw_stock is not None:
            old_stock = int(raw_stock)
        old_price = _to_decimal(existing.get("price_after_discount"))

    # Always refresh the current snapshot first so history FK can reference sku.
    client.table("product_stock_current").upsert(
        {
            "sku": sku,
            "store_name": store_name,
            "url": url,
            "stock_level": new_stock,
            "price_after_discount": new_price_value,
            "last_checked": now_iso,
        }
    ).execute()

    stock_changed = old_stock is None or old_stock != new_stock
    price_changed = _prices_differ(old_price, new_price)

    if stock_changed or price_changed:
        client.table("product_stock_history").insert(
            {
                "sku": sku,
                "stock_level": new_stock,
                "price_after_discount": new_price_value,
            }
        ).execute()
        logger.info(
            "History written for sku=%s (stock %s->%s, price %s->%s)",
            sku,
            old_stock,
            new_stock,
            old_price,
            new_price,
        )
    else:
        logger.debug(
            "No stock/price change for sku=%s (stock=%s, price=%s)",
            sku,
            new_stock,
            new_price,
        )
