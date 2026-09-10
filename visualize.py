"""
Visualize the latest scraped stock levels and calculate sales metrics.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
from urllib.parse import urlparse

import matplotlib.pyplot as plt

from db import get_supabase_client


def _parse_timestamp(value: str | None) -> datetime | None:
    if not value or not isinstance(value, str):
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


def fetch_latest_stock_rows(store_name: str | None = None) -> list[dict]:
    """Fetch current stock snapshot."""
    client = get_supabase_client()
    query = (
        client.table("product_stock_current")
        .select("sku,store_name,url,stock_level,price_after_discount,last_checked")
        .order("stock_level", desc=True)
    )
    if store_name:
        query = query.eq("store_name", store_name)

    response = query.execute()
    rows = response.data or []
    if not rows:
        return []

    timestamps = [
        ts for ts in (_parse_timestamp(r.get("last_checked")) for r in rows) if ts
    ]
    if not timestamps:
        return rows

    latest = max(timestamps)
    tolerance_seconds = 2 * 60 * 60
    latest_rows = [
        r for r in rows 
        if _parse_timestamp(r.get("last_checked")) 
        and abs((latest - _parse_timestamp(r.get("last_checked"))).total_seconds()) <= tolerance_seconds
    ]

    latest_rows.sort(key=lambda r: int(r.get("stock_level") or 0), reverse=True)
    return latest_rows


def calculate_sales() -> tuple[list[dict], datetime | None, datetime | None]:
    """
    Calculate historical sales and revenue for all products.
    Returns sales data, earliest date, and latest date.
    """
    client = get_supabase_client()
    query = client.table("product_stock_history").select("sku,stock_level,price_after_discount,changed_at")
    
    response = query.execute()
    rows = response.data or []

    # Hitta periodens start och slut
    timestamps = [_parse_timestamp(r.get("changed_at")) for r in rows]
    valid_timestamps = [ts for ts in timestamps if ts is not None]
    start_date = min(valid_timestamps) if valid_timestamps else None
    end_date = max(valid_timestamps) if valid_timestamps else None

    # Group records by SKU
    history_by_sku: dict[str, list[dict]] = {}
    for r in rows:
        sku = str(r.get("sku") or "unknown")
        history_by_sku.setdefault(sku, []).append(r)

    sales_data = []
    for sku, records in history_by_sku.items():
        records.sort(key=lambda x: _parse_timestamp(x.get("changed_at")) or datetime.min.replace(tzinfo=timezone.utc))
        
        total_sold = 0
        total_revenue = 0.0
        prev_stock = None

        for rec in records:
            stock = int(rec.get("stock_level") or 0)
            price = float(rec.get("price_after_discount") or 0.0)

            if prev_stock is not None and stock < prev_stock:
                sold = prev_stock - stock
                total_sold += sold
                total_revenue += sold * price
            
            prev_stock = stock
            
        sales_data.append({
            "sku": sku,
            "total_sold": total_sold,
            "total_revenue": total_revenue
        })

    sales_data.sort(key=lambda x: x["total_sold"], reverse=True)
    return sales_data, start_date, end_date


def _label_for_row(row: dict) -> str:
    """Short chart label."""
    sku = str(row.get("sku") or "?")
    price = row.get("price_after_discount")
    price_bit = f", {price} kr" if price is not None else ""
    url = row.get("url")
    if isinstance(url, str) and url:
        path = urlparse(url).path.rstrip("/")
        slug = path.split("/")[-1] if path else ""
        if slug:
            if len(slug) > 36:
                slug = slug[:33] + "..."
            return f"{slug} ({sku}{price_bit})"
    return f"{sku}{price_bit}"


def plot_stock_levels(rows: list[dict], *, top: int | None = None, title: str | None = None, save_path: str | None = None) -> None:
    """Bar chart of products sorted by available stock."""
    if not rows:
        return

    data = rows[:top] if top and top > 0 else rows
    labels = [_label_for_row(r) for r in data]
    stocks = [int(r.get("stock_level") or 0) for r in data]
    latest_ts = max((t for t in (_parse_timestamp(r.get("last_checked")) for r in data) if t), default=None)
    
    store = data[0].get("store_name") or "store"
    when = latest_ts.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M UTC") if latest_ts else "unknown time"
    chart_title = title or f"{store}: stock by product (latest scrape {when})"

    fig_height = max(4.0, 0.28 * len(data) + 1.5)
    fig, ax = plt.subplots(figsize=(12, fig_height))

    y_pos = range(len(data))
    ax.barh(list(y_pos), list(reversed(stocks)), color="#2f6fed")
    ax.set_yticks(list(y_pos))
    ax.set_yticklabels(list(reversed(labels)), fontsize=8)
    ax.set_xlabel("Units available (stock_level)")
    ax.set_ylabel("Product")
    ax.set_title(chart_title)
    ax.grid(axis="x", linestyle="--", alpha=0.35)

    fig.tight_layout()

    if save_path:
        fig.savefig(save_path, dpi=150, bbox_inches="tight")
        print(f"Saved chart to {save_path}")

    plt.show()


def main() -> None:
    parser = argparse.ArgumentParser(description="Plot stock and calculate sales metrics.")
    parser.add_argument("--store", default="RevolutionRace", help="Filter by store_name")
    parser.add_argument("--top", type=int, default=30, help="Plot top N products (0 = all)")
    parser.add_argument("--save", default="", help="Optional save path")
    args = parser.parse_args()

    store_name = args.store.strip() or None
    
    # 1. Fetch & Plot Current Stock
    rows = fetch_latest_stock_rows(store_name=store_name)
    if rows:
        print(f"Loaded {len(rows)} products from latest scrape. Displaying top {args.top}.")
        plot_stock_levels(rows, top=args.top or None, save_path=args.save or None)
    
    # 2. Calculate & Print Sales
    try:
        sales_data, start_date, end_date = calculate_sales()
        if not sales_data:
            print("Ingen försäljningsdata tillgänglig.")
        else:
            # Beräkna total omsättning över alla produkter
            total_revenue_all = sum(item["total_revenue"] for item in sales_data)
            
            start_str = start_date.strftime("%Y-%m-%d %H:%M") if start_date else "Okänt datum"
            end_str = end_date.strftime("%Y-%m-%d %H:%M") if end_date else "Okänt datum"
            
            print(f"\n======================================")
            print(f" TOTAL OMSÄTTNING: {total_revenue_all:,.2f} kr")
            print(f" Period: {start_str} - {end_str}")
            print(f"======================================")
            
            print(f"\n--- TOPP {args.top} PRODUKTER ---")
            for i, item in enumerate(sales_data[:args.top], start=1):
                print(f"{i}. SKU: {item['sku']:<12} | Sålda: {item['total_sold']:<4} | Omsättning: {item['total_revenue']:.2f} kr")
    except Exception as e:
        print(f"Fel vid beräkning av försäljning: {e}")


if __name__ == "__main__":
    main()