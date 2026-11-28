"""
Vuxen.se stock scraper.

Discovers products via category listings sorted by popularity (Mest sålda),
fetches SKU / price / stockQuantity from product JSON (XHR), then upserts to
Supabase and writes a CSV — using the same anti-block patterns as RevolutionRace.
"""

from __future__ import annotations

import csv
import json
import logging
import os
import re
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urljoin, urlparse, urlencode

import cloudscraper

from db import upsert_stock_batch
from scrapers.errors import ScrapeError
from scrapers.transports.common import RateLimiter, fetch, make_session

logger = logging.getLogger(__name__)

BASE_URL = "https://www.vuxen.se"
STORE_NAME = "Vuxen"
PAGE_SIZE = 500
# Top N products per category (already sorted by popularity / Mest sålda).
# Override with env VUXEN_MAX_PER_CATEGORY for cheaper manual Actions runs.
MAX_PER_CATEGORY = int(os.environ.get("VUXEN_MAX_PER_CATEGORY", "100"))
REQUEST_DELAY = (2.0, 5.0)
# Every request (listing + PDP) waits on this limiter: min spacing + jitter.
_LIMITER = RateLimiter(REQUEST_DELAY[0], jitter=REQUEST_DELAY[1] - REQUEST_DELAY[0])
VUXEN_WORKERS = max(1, int(os.environ.get("VUXEN_WORKERS", "2")))
DB_FLUSH_EVERY = int(os.environ.get("DB_FLUSH_EVERY", "100"))

# Paths robots.txt disallows (and other non-catalog targets).
DISALLOWED_PREFIXES = (
    "/sok",
    "/kassan",
    "/campaigns",
    "/mina-sidor",
    "/kundservice",
    "/cart",
)

BROWSER_HEADERS = {
    "accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "accept-language": "sv-SE,sv;q=0.9,en-US;q=0.8,en;q=0.7",
    "origin": BASE_URL,
    "referer": f"{BASE_URL}/",
    "sec-ch-ua": '"Not;A=Brand";v="8", "Chromium";v="150", "Google Chrome";v="150"',
    "sec-ch-ua-mobile": "?0",
    "sec-ch-ua-platform": '"Windows"',
    "sec-fetch-dest": "document",
    "sec-fetch-mode": "navigate",
    "sec-fetch-site": "same-origin",
    "user-agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/150.0.0.0 Safari/537.36"
    ),
}

XHR_HEADERS = {
    "Accept": "application/json",
    "X-Requested-With": "XMLHttpRequest",
    "sec-fetch-dest": "empty",
    "sec-fetch-mode": "cors",
    "sec-fetch-site": "same-origin",
}


def _create_session() -> cloudscraper.CloudScraper:
    """Create the HTTP session via the shared transport."""
    return make_session(BROWSER_HEADERS)


def _warm_session(session: cloudscraper.CloudScraper) -> str:
    """
    Step 0: Hit the homepage for fresh cookies/session tokens.

    Returns the HTML body (used to bootstrap APP_SHELL_DATA / mainMenu).
    """
    logger.info("Warming Vuxen session via homepage GET %s", BASE_URL)
    response = session.get(BASE_URL, timeout=60)
    response.raise_for_status()
    logger.info(
        "Homepage OK (status=%s, cookies=%d)",
        response.status_code,
        len(session.cookies),
    )
    return response.text


def _request_with_retries(
    session: cloudscraper.CloudScraper,
    method: str,
    url: str,
    **kwargs: Any,
):
    """All Vuxen HTTP goes through the shared transport and rate limiter."""
    return fetch(session, method, url, limiter=_LIMITER, **kwargs)


def _absolute_url(path_or_url: str) -> str:
    if path_or_url.startswith("http"):
        return path_or_url
    return urljoin(BASE_URL, path_or_url)


def _normalize_path(url: str) -> str:
    parsed = urlparse(url if url.startswith("http") else _absolute_url(url))
    path = parsed.path.rstrip("/") or "/"
    return path


def _is_allowed_path(path: str) -> bool:
    for prefix in DISALLOWED_PREFIXES:
        if path == prefix or path.startswith(prefix + "/"):
            return False
    return True


def _extract_app_shell_data(html: str) -> dict[str, Any] | None:
    """Parse window.APP_SHELL_DATA from homepage HTML."""
    match = re.search(
        r"window\.APP_SHELL_DATA\s*=\s*(\{.*?})\s*;\s*\n?\s*window\.",
        html,
        re.DOTALL,
    )
    if not match:
        match = re.search(
            r"window\.APP_SHELL_DATA\s*=\s*(\{.*})\s*;",
            html,
            re.DOTALL,
        )
    if not match:
        return None
    try:
        data = json.loads(match.group(1))
    except json.JSONDecodeError:
        logger.warning("Failed to JSON-decode APP_SHELL_DATA")
        return None
    return data if isinstance(data, dict) else None


def _collect_leaf_category_paths(menu: Any) -> list[str]:
    """Return leaf category paths from mainMenu (nodes with empty/missing children)."""
    leaves: list[str] = []
    seen: set[str] = set()

    def walk(node: Any) -> None:
        if isinstance(node, list):
            for item in node:
                walk(item)
            return
        if not isinstance(node, dict):
            return

        url = node.get("url")
        children = node.get("children")
        has_children = isinstance(children, list) and len(children) > 0

        if has_children:
            for child in children:
                walk(child)
            return

        if isinstance(url, str) and url.startswith("/"):
            path = _normalize_path(url)
            if _is_allowed_path(path) and path not in seen:
                seen.add(path)
                leaves.append(path)

    walk(menu)
    return leaves


def discover_categories(session: cloudscraper.CloudScraper, homepage_html: str) -> list[str]:
    """
    Discover leaf category paths from the site main menu.

    Falls back to a small seed list if APP_SHELL_DATA cannot be parsed.
    """
    shell = _extract_app_shell_data(homepage_html)
    categories: list[str] = []
    if shell:
        for key in ("mainMenu", "mobileMenu"):
            menu = shell.get(key)
            if menu:
                categories = _collect_leaf_category_paths(menu)
                if categories:
                    break

    if not categories:
        logger.warning("Menu discovery failed; using seed categories")
        categories = [
            "/sexleksaker",
            "/lingerie",
            "/kondomeriet",
            "/nodvandiga-sexsaker",
            "/forspel-romantik-etc",
            "/nyheter",
        ]

    logger.info("Discovered %d leaf categories", len(categories))
    return categories


def _parse_product_list_payload(payload: Any) -> tuple[list[dict[str, Any]], int | None]:
    """Normalize category JSON which may be a full view-model or a bare product list."""
    if isinstance(payload, list):
        items = [p for p in payload if isinstance(p, dict)]
        return items, None

    if not isinstance(payload, dict):
        return [], None

    products_block = payload.get("products")
    if isinstance(products_block, dict):
        raw = products_block.get("products")
        items = [p for p in raw if isinstance(p, dict)] if isinstance(raw, list) else []
        total = products_block.get("totalProductCount")
        total_int = int(total) if isinstance(total, (int, float)) else None
        return items, total_int

    if isinstance(products_block, list):
        items = [p for p in products_block if isinstance(p, dict)]
        return items, None

    return [], None


def fetch_category_products_by_popularity(
    session: cloudscraper.CloudScraper,
    category_path: str,
    *,
    limit: int = MAX_PER_CATEGORY,
) -> list[str]:
    """
    Fetch top `limit` product URLs for a category sorted by popularity (Mest sålda).

    Paginates with count/skip only when limit > PAGE_SIZE; otherwise one request.
    """
    category_url = _absolute_url(category_path)
    ordered_urls: list[str] = []
    seen: set[str] = set()
    skip = 0
    total: int | None = None
    limit = max(1, int(limit))

    while len(ordered_urls) < limit:
        if skip == 0:
            # Ask only for the top-N we need (e.g. 100), not a full page of 500.
            params = {"sortBy": "popularity", "count": min(PAGE_SIZE, limit)}
        else:
            remaining = limit - len(ordered_urls)
            params = {
                "sortBy": "popularity",
                "count": skip + min(PAGE_SIZE, remaining),
                "skip": skip,
            }

        url = f"{category_url}?{urlencode(params)}"
        response = _request_with_retries(
            session,
            "GET",
            url,
            headers={**session.headers, **XHR_HEADERS, "referer": category_url},
        )

        try:
            payload = response.json()
        except ValueError:
            logger.warning("Non-JSON category response for %s (skip=%s)", category_path, skip)
            break

        items, page_total = _parse_product_list_payload(payload)
        if page_total is not None:
            total = page_total

        if not items:
            break

        for item in items:
            if len(ordered_urls) >= limit:
                break
            rel = item.get("url")
            if not isinstance(rel, str) or not rel:
                continue
            abs_url = _absolute_url(rel)
            if abs_url not in seen:
                seen.add(abs_url)
                ordered_urls.append(abs_url)

        logger.info(
            "Category %s: fetched %d/%d products (category total=%s, skip=%d)",
            category_path,
            len(ordered_urls),
            limit,
            total if total is not None else "?",
            skip,
        )

        if len(ordered_urls) >= limit:
            break
        # Fewer items than requested → end of category.
        requested = params["count"] - skip if skip else params["count"]
        if len(items) < requested:
            break
        if total is not None and len(ordered_urls) >= total:
            break

        skip += PAGE_SIZE

    return ordered_urls[:limit]


def _coerce_price(value: Any) -> float | None:
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, dict):
        for key in ("current", "min", "max", "value", "amount", "price"):
            raw = value.get(key)
            if isinstance(raw, (int, float)):
                return float(raw)
            if isinstance(raw, str):
                try:
                    return float(raw.replace(",", ".").replace(" ", ""))
                except ValueError:
                    continue
    if isinstance(value, str):
        try:
            return float(value.replace(",", ".").replace(" ", ""))
        except ValueError:
            return None
    return None


def _price_from_json_ld(payload: Any) -> float | None:
    """Fallback: offers[0].price from embedded jsonLd on the view model."""
    json_ld = None
    if isinstance(payload, dict):
        json_ld = payload.get("jsonLd")
    if json_ld is None:
        return None

    candidates = json_ld if isinstance(json_ld, list) else [json_ld]
    for block in candidates:
        if not isinstance(block, dict):
            continue
        offers = block.get("offers")
        if isinstance(offers, dict):
            price = _coerce_price(offers.get("price"))
            if price is not None:
                return price
        if isinstance(offers, list):
            for offer in offers:
                if isinstance(offer, dict):
                    price = _coerce_price(offer.get("price"))
                    if price is not None:
                        return price
    return None


def fetch_product_details(
    session: cloudscraper.CloudScraper,
    product_url: str,
) -> tuple[str | None, float | None, int | None, str]:
    """
    XHR GET product page JSON.

    Returns (sku, price_after_discount, stock_level, absolute_url).
    """
    abs_url = _absolute_url(product_url)
    response = _request_with_retries(
        session,
        "GET",
        abs_url,
        headers={**session.headers, **XHR_HEADERS, "referer": f"{BASE_URL}/"},
    )

    try:
        payload = response.json()
    except ValueError:
        logger.warning("Non-JSON product response for %s", abs_url)
        return None, None, None, abs_url

    if not isinstance(payload, dict):
        return None, None, None, abs_url

    sku = payload.get("sku") or payload.get("productCode")
    if not isinstance(sku, str) or not sku.strip():
        sku = None
    else:
        sku = sku.strip()

    price_block = payload.get("price")
    price = _coerce_price(price_block)
    if price is None:
        price = _price_from_json_ld(payload)

    stock_raw = payload.get("stockQuantity")
    stock: int | None = None
    if isinstance(stock_raw, (int, float)):
        stock = int(stock_raw)

    canonical = payload.get("canonicalUrl") or payload.get("url")
    if isinstance(canonical, str) and canonical:
        abs_url = _absolute_url(canonical)

    return sku, price, stock, abs_url


def _write_csv_row(csv_path: Path, row: dict[str, Any], *, write_header: bool) -> None:
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "sku",
        "price_after_discount",
        "stock_level",
        "url",
        "scraped_at",
    ]
    with csv_path.open("a", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        if write_header:
            writer.writeheader()
        writer.writerow(row)


_thread_local = threading.local()


def _worker_session(base: cloudscraper.CloudScraper) -> cloudscraper.CloudScraper:
    """One session per pool thread, seeded with the warmed cookies."""
    session = getattr(_thread_local, "session", None)
    if session is None:
        session = _create_session()
        session.cookies.update(base.cookies)
        _thread_local.session = session
    return session


def scrape_vuxen_catalog() -> dict[str, int]:
    """
    Vuxen scrape: top MAX_PER_CATEGORY products per leaf category (by popularity)
    → PDP details → Supabase + CSV.

    PDP requests run on a small thread pool behind the shared rate limiter.
    CSV and DB writes stay on the main thread. Raises ScrapeError when the
    run cannot produce a result or stores nothing.
    """
    logger.info(
        "Starting Vuxen scrape (max %d products per category, workers=%d)",
        MAX_PER_CATEGORY,
        VUXEN_WORKERS,
    )
    session = _create_session()

    try:
        homepage_html = _warm_session(session)
    except Exception as exc:
        raise ScrapeError(f"Vuxen: session warm-up failed: {exc}") from exc

    try:
        categories = discover_categories(session, homepage_html)
    except Exception as exc:
        raise ScrapeError(f"Vuxen: category discovery failed: {exc}") from exc
    if not categories:
        raise ScrapeError("Vuxen: no categories discovered")

    # Collect unique product URLs in first-seen (popularity-preserving) order.
    product_urls: list[str] = []
    seen_urls: set[str] = set()
    category_failures = 0

    for index, category_path in enumerate(categories):
        try:
            urls = fetch_category_products_by_popularity(
                session, category_path, limit=MAX_PER_CATEGORY
            )
            added = 0
            for url in urls:
                if url not in seen_urls:
                    seen_urls.add(url)
                    product_urls.append(url)
                    added += 1
            logger.info(
                "Category %s done: %d urls (%d new) [%d/%d categories]",
                category_path,
                len(urls),
                added,
                index + 1,
                len(categories),
            )
        except Exception:
            category_failures += 1
            logger.exception("Error fetching category %s — continuing", category_path)

    if category_failures == len(categories):
        raise ScrapeError("Vuxen: every category listing failed")
    if not product_urls:
        raise ScrapeError("Vuxen: no product URLs collected")

    stats = {
        "categories": len(categories),
        "category_failures": category_failures,
        "candidates": len(product_urls),
        "stored": 0,
        "skipped": 0,
        "failed": 0,
    }
    logger.info("Collected %d unique product URLs; fetching PDP details", len(product_urls))

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    csv_path = Path("data") / f"vuxen_stock_{stamp}.csv"
    header_needed = True

    seen_skus: set[str] = set()
    pending_rows: list[dict] = []

    def flush_pending(*, reason: str) -> None:
        nonlocal pending_rows
        if not pending_rows:
            return
        try:
            result = upsert_stock_batch(pending_rows)
            stats["stored"] += int(result.get("upserted", len(pending_rows)))
            logger.info(
                "Vuxen DB flush (%s): upserted=%s history=%s rows=%d",
                reason,
                result.get("upserted"),
                result.get("history_written"),
                len(pending_rows),
            )
        except Exception:
            stats["failed"] += len(pending_rows)
            logger.exception("Failed bulk upsert for Vuxen (%s)", reason)
        pending_rows = []

    def _fetch_one(product_url: str):
        return fetch_product_details(_worker_session(session), product_url)

    with ThreadPoolExecutor(max_workers=VUXEN_WORKERS) as pool:
        futures = {pool.submit(_fetch_one, url): url for url in product_urls}
        for done, future in enumerate(as_completed(futures), start=1):
            product_url = futures[future]
            try:
                sku, price, stock, abs_url = future.result()
            except Exception:
                stats["failed"] += 1
                logger.exception("Error processing product %s — continuing", product_url)
                continue

            if stock is None:
                logger.warning("Missing stockQuantity for %s — skipping", product_url)
                stats["skipped"] += 1
            elif not sku:
                logger.warning("Missing sku for %s — skipping", product_url)
                stats["skipped"] += 1
            elif sku in seen_skus:
                logger.debug("Duplicate sku=%s — skipping second URL", sku)
                stats["skipped"] += 1
            else:
                seen_skus.add(sku)
                pending_rows.append(
                    {
                        "sku": sku,
                        "store_name": STORE_NAME,
                        "url": abs_url,
                        "stock_level": stock,
                        "price_after_discount": price,
                    }
                )
                _write_csv_row(
                    csv_path,
                    {
                        "sku": sku,
                        "price_after_discount": price if price is not None else "",
                        "stock_level": stock,
                        "url": abs_url,
                        "scraped_at": datetime.now(timezone.utc).isoformat(),
                    },
                    write_header=header_needed,
                )
                header_needed = False
                logger.info(
                    "Queued %s stock=%s price=%s (%d/%d)",
                    sku,
                    stock,
                    price,
                    done,
                    len(product_urls),
                )
                if len(pending_rows) >= DB_FLUSH_EVERY:
                    flush_pending(reason="chunk")

    flush_pending(reason="final")
    logger.info("Vuxen done: %s csv=%s", stats, csv_path if stats["stored"] else "(none)")

    if stats["stored"] == 0:
        raise ScrapeError(
            f"Vuxen: 0 products stored (candidates={stats['candidates']}, "
            f"failed={stats['failed']}, skipped={stats['skipped']})"
        )
    return stats


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    scrape_vuxen_catalog()
