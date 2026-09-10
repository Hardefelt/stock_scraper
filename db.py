"""
Database layer for stock monitoring with delta storage.

Preferred path: upsert_stock_batch() → Postgres RPC upsert_stock_batch(jsonb)
so one scrape run does a handful of DB round-trips instead of 2–3 per SKU.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Sequence, TypedDict

from dotenv import load_dotenv
from supabase import Client, create_client

load_dotenv()

logger = logging.getLogger(__name__)

_client: Client | None = None
_schema_checked: bool = False

# Keep RPC payloads modest (PostgREST / statement size).
DEFAULT_BATCH_SIZE = 200

MISSING_PRICE_COLUMN_SQL = """
ALTER TABLE product_stock_current
    ADD COLUMN IF NOT EXISTS price_after_discount NUMERIC;

ALTER TABLE product_stock_history
    ADD COLUMN IF NOT EXISTS price_after_discount NUMERIC;
""".strip()

MISSING_RPC_SQL = (
    "Kör migrate_upsert_stock_batch.sql i Supabase SQL Editor "
    "(eller: supabase db query --linked -f migrate_upsert_stock_batch.sql)."
)


class StockRecord(TypedDict, total=False):
    sku: str
    store_name: str
    url: str
    stock_level: int
    price_after_discount: float | int | None
    last_checked: str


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


def _normalize_record(record: dict[str, Any], *, now_iso: str) -> dict[str, Any] | None:
    sku = record.get("sku")
    store_name = record.get("store_name")
    url = record.get("url")
    stock = record.get("stock_level")
    if not isinstance(sku, str) or not sku.strip():
        return None
    if not isinstance(store_name, str) or not store_name.strip():
        return None
    if not isinstance(url, str) or not url.strip():
        return None
    try:
        stock_int = int(stock)
    except (TypeError, ValueError):
        return None

    price = _to_decimal(record.get("price_after_discount"))
    return {
        "sku": sku.strip(),
        "store_name": store_name.strip(),
        "url": url.strip(),
        "stock_level": stock_int,
        "price_after_discount": float(price) if price is not None else None,
        "last_checked": record.get("last_checked") or now_iso,
    }


def _chunked(items: Sequence[Any], size: int) -> list[Sequence[Any]]:
    return [items[i : i + size] for i in range(0, len(items), size)]


def upsert_stock_batch(
    records: Sequence[dict[str, Any]],
    *,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> dict[str, int]:
    """
    Bulk upsert current stock/price and append history only on change.

    Uses the Postgres function upsert_stock_batch(jsonb) via RPC so delta
    comparison happens on the database server in one round-trip per chunk.
    """
    if not records:
        return {"upserted": 0, "history_written": 0}

    ensure_schema()
    client = get_supabase_client()
    now_iso = datetime.now(timezone.utc).isoformat()

    payload: list[dict[str, Any]] = []
    seen_skus: set[str] = set()
    for raw in records:
        normalized = _normalize_record(raw, now_iso=now_iso)
        if normalized is None:
            continue
        sku = normalized["sku"]
        # Last write wins if the same SKU appears twice in one scrape.
        if sku in seen_skus:
            payload = [row for row in payload if row["sku"] != sku]
        seen_skus.add(sku)
        payload.append(normalized)

    if not payload:
        return {"upserted": 0, "history_written": 0}

    upserted = 0
    history_written = 0

    for chunk in _chunked(payload, max(1, batch_size)):
        try:
            response = client.rpc(
                "upsert_stock_batch",
                {"items": list(chunk)},
            ).execute()
        except Exception as exc:
            message = str(exc)
            if "upsert_stock_batch" in message or "PGRST202" in message or "42883" in message:
                raise RuntimeError(
                    "Database saknar RPC-funktionen upsert_stock_batch. "
                    f"{MISSING_RPC_SQL}"
                ) from exc
            raise

        data = response.data
        if isinstance(data, dict):
            upserted += int(data.get("upserted") or 0)
            history_written += int(data.get("history_written") or 0)
        elif isinstance(data, list) and data and isinstance(data[0], dict):
            upserted += int(data[0].get("upserted") or 0)
            history_written += int(data[0].get("history_written") or 0)
        else:
            upserted += len(chunk)

        logger.info(
            "Batch upsert chunk size=%d (running totals upserted=%d history=%d)",
            len(chunk),
            upserted,
            history_written,
        )

    return {"upserted": upserted, "history_written": history_written}


def upsert_stock(
    sku: str,
    store_name: str,
    url: str,
    new_stock: int,
    price_after_discount: float | int | Decimal | None = None,
) -> None:
    """
    Upsert a single SKU (thin wrapper around upsert_stock_batch).

    Prefer upsert_stock_batch() from scrapers to minimize API round-trips.
    """
    result = upsert_stock_batch(
        [
            {
                "sku": sku,
                "store_name": store_name,
                "url": url,
                "stock_level": new_stock,
                "price_after_discount": (
                    float(price_after_discount)
                    if isinstance(price_after_discount, Decimal)
                    else price_after_discount
                ),
            }
        ]
    )
    logger.debug("Single upsert_stock result=%s", result)
