"""
Visualize the latest scraped stock levels from Supabase.

Fetches product_stock_current, keeps rows from the most recent scrape
(max last_checked), sorts by stock_level descending, and plots a bar chart.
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
        # Supabase returns ISO timestamps; normalize Zulu suffix.
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


def fetch_latest_stock_rows(store_name: str | None = None) -> list[dict]:
    """
    Load current stock rows and keep only those from the latest scrape window.

    product_stock_current is a per-SKU snapshot; we take the global max
    last_checked and keep rows checked within a small tolerance of that time
    (same scrape run).
    """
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
        ts
        for ts in (_parse_timestamp(r.get("last_checked")) for r in rows)
        if ts is not None
    ]
    if not timestamps:
        return rows

    latest = max(timestamps)
    # Same scrape: within 2 hours of the newest last_checked.
    tolerance_seconds = 2 * 60 * 60
    latest_rows: list[dict] = []
    for row in rows:
        ts = _parse_timestamp(row.get("last_checked"))
        if ts is None:
            continue
        if abs((latest - ts).total_seconds()) <= tolerance_seconds:
            latest_rows.append(row)

    # Already ordered by stock_level desc from the query; re-sort to be sure.
    latest_rows.sort(key=lambda r: int(r.get("stock_level") or 0), reverse=True)
    return latest_rows


def _label_for_row(row: dict) -> str:
    """Short chart label: prefer last path segment of URL, else SKU (+ price)."""
    sku = str(row.get("sku") or "?")
    price = row.get("price_after_discount")
    price_bit = f", {price} kr" if price is not None else ""
    url = row.get("url")
    if isinstance(url, str) and url:
        path = urlparse(url).path.rstrip("/")
        slug = path.split("/")[-1] if path else ""
        if slug:
            # Keep labels readable on the axis.
            if len(slug) > 36:
                slug = slug[:33] + "..."
            return f"{slug} ({sku}{price_bit})"
    return f"{sku}{price_bit}"

def plot_stock_levels(
    rows: list[dict],
    *,
    top: int | None = None,
    title: str | None = None,
    save_path: str | None = None,
) -> None:
    """Bar chart of products sorted by available stock (highest first)."""
    if not rows:
        raise SystemExit("No stock rows found. Run the scraper first.")

    data = rows[:top] if top and top > 0 else rows
    labels = [_label_for_row(r) for r in data]
    stocks = [int(r.get("stock_level") or 0) for r in data]

    latest_ts = max(
        (t for t in (_parse_timestamp(r.get("last_checked")) for r in data) if t),
        default=None,
    )
    store = data[0].get("store_name") or "store"
    when = (
        latest_ts.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
        if latest_ts
        else "unknown time"
    )
    chart_title = title or f"{store}: stock by product (latest scrape {when})"

    # Horizontal bars read better with many product names.
    fig_height = max(4.0, 0.28 * len(data) + 1.5)
    fig, ax = plt.subplots(figsize=(12, fig_height))

    y_pos = range(len(data))
    # Reverse draw order so highest stock appears at the top.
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
    parser = argparse.ArgumentParser(
        description="Plot latest scraped products sorted by available stock."
    )
    parser.add_argument(
        "--store",
        default="RevolutionRace",
        help="Filter by store_name (default: RevolutionRace). Use '' for all.",
    )
    parser.add_argument(
        "--top",
        type=int,
        default=0,
        help="Only plot the top N products by stock (0 = all).",
    )
    parser.add_argument(
        "--save",
        default="",
        help="Optional path to save the figure (e.g. stock_chart.png).",
    )
    args = parser.parse_args()

    store_name = args.store.strip() or None
    rows = fetch_latest_stock_rows(store_name=store_name)
    print(f"Loaded {len(rows)} products from latest scrape.")
    if rows:
        print(
            f"Highest stock: {rows[0].get('sku')} = {rows[0].get('stock_level')}"
        )
        print(
            f"Lowest stock:  {rows[-1].get('sku')} = {rows[-1].get('stock_level')}"
        )

    plot_stock_levels(
        rows,
        top=args.top or None,
        save_path=args.save or None,
    )


if __name__ == "__main__":
    main()
