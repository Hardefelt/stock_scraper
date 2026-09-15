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
import random
import re
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urljoin, urlparse, urlencode

import cloudscraper

from db import upsert_stock_batch

logger = logging.getLogger(__name__)

BASE_URL = "https://www.vuxen.se"
STORE_NAME = "Vuxen"
HTTP_MAX_RETRIES = 3
RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}
PAGE_SIZE = 500
# Top N products per category (already sorted by popularity / Mest sålda).
# Override with env VUXEN_MAX_PER_CATEGORY for cheaper manual Actions runs.
MAX_PER_CATEGORY = int(os.environ.get("VUXEN_MAX_PER_CATEGORY", "100"))
REQUEST_DELAY = (2.0, 5.0)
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
    """Create a cloudscraper session that can bypass common bot challenges."""
    session = cloudscraper.create_scraper(
        browser={"browser": "chrome", "platform": "windows", "mobile": False}
    )
    session.headers.update(BROWSER_HEADERS)
    return session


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


def _polite_sleep() -> None:
    delay = random.uniform(*REQUEST_DELAY)
    logger.debug("Sleeping %.2fs", delay)
    time.sleep(delay)


def _request_with_retries(
    session: cloudscraper.CloudScraper,
    method: str,
    url: str,
    *,
    max_retries: int = HTTP_MAX_RETRIES,
    **kwargs: Any,
):
    """HTTP helper with retries for transient 429/5xx / network errors."""
    last_error: Exception | None = None

    for attempt in range(max_retries):
        try:
            response = session.request(method, url, timeout=90, **kwargs)
            if response.status_code in RETRYABLE_STATUS_CODES:
                wait = (2**attempt) + random.uniform(1.0, 3.0)
                logger.warning(
                    "Retryable HTTP %s for %s %s (attempt %d/%d); sleeping %.1fs",
                    response.status_code,
                    method.upper(),
                    url.split("?", 1)[0],
                    attempt + 1,
                    max_retries,
                    wait,
                )
                if attempt >= max_retries - 1:
                    response.raise_for_status()
                time.sleep(wait)
                continue
            response.raise_for_status()
            return response
        except Exception as exc:
            status = getattr(getattr(exc, "response", None), "status_code", None)
            if status is not None and status not in RETRYABLE_STATUS_CODES:
                raise
            last_error = exc
            if attempt >= max_retries - 1:
                break
            wait = (2**attempt) + random.uniform(1.0, 3.0)
            logger.warning(
                "Request error on %s %s (attempt %d/%d): %s; sleeping %.1fs",
                method.upper(),
                url.split("?", 1)[0],
                attempt + 1,
                max_retries,
                exc,
                wait,
            )
            time.sleep(wait)

    if last_error is not None:
        raise last_error
    raise RuntimeError(f"Request failed after {max_retries} attempts: {method} {url}")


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
        _polite_sleep()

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


def scrape_vuxen_catalog() -> None:
    """
    Vuxen scrape: top MAX_PER_CATEGORY products per leaf category (by popularity)
    → PDP details → Supabase + CSV.
    """
    logger.info(
        "Starting Vuxen scrape (max %d products per category)",
        MAX_PER_CATEGORY,
    )
    session = _create_session()

    try:
        homepage_html = _warm_session(session)
    except Exception:
        logger.exception("Failed to warm Vuxen session; aborting")
        return

    try:
        categories = discover_categories(session, homepage_html)
    except Exception:
        logger.exception("Failed to discover categories; aborting")
        return

    if not categories:
        logger.warning("No categories discovered; nothing to do")
        return

    # Collect unique product URLs in first-seen (popularity-preserving) order.
    product_urls: list[str] = []
    seen_urls: set[str] = set()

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
            logger.exception(
                "Error fetching category %s — continuing",
                category_path,
            )

        if index < len(categories) - 1:
            _polite_sleep()

    if not product_urls:
        logger.warning("No product URLs collected; nothing to do")
        return

    logger.info("Collected %d unique product URLs; fetching PDP details", len(product_urls))

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    csv_path = Path("data") / f"vuxen_stock_{stamp}.csv"
    header_needed = True

    success = 0
    skipped = 0
    failed = 0
    seen_skus: set[str] = set()
    pending_rows: list[dict] = []

    def flush_pending(*, reason: str) -> None:
        nonlocal pending_rows, failed
        if not pending_rows:
            return
        try:
            result = upsert_stock_batch(pending_rows)
            logger.info(
                "Vuxen DB flush (%s): upserted=%s history=%s rows=%d",
                reason,
                result.get("upserted"),
                result.get("history_written"),
                len(pending_rows),
            )
            pending_rows = []
        except Exception:
            failed += len(pending_rows)
            logger.exception("Failed bulk upsert for Vuxen (%s)", reason)
            pending_rows = []

    for index, product_url in enumerate(product_urls):
        try:
            sku, price, stock, abs_url = fetch_product_details(session, product_url)

            if stock is None:
                logger.warning("Missing stockQuantity for %s — skipping", product_url)
                skipped += 1
            elif not sku:
                logger.warning("Missing sku for %s — skipping", product_url)
                skipped += 1
            elif sku in seen_skus:
                logger.debug("Duplicate sku=%s — skipping second URL", sku)
                skipped += 1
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
                scraped_at = datetime.now(timezone.utc).isoformat()
                _write_csv_row(
                    csv_path,
                    {
                        "sku": sku,
                        "price_after_discount": price if price is not None else "",
                        "stock_level": stock,
                        "url": abs_url,
                        "scraped_at": scraped_at,
                    },
                    write_header=header_needed,
                )
                header_needed = False
                success += 1
                logger.info(
                    "Queued %s stock=%s price=%s (%d/%d)",
                    sku,
                    stock,
                    price,
                    index + 1,
                    len(product_urls),
                )
                if len(pending_rows) >= DB_FLUSH_EVERY:
                    flush_pending(reason="chunk")
        except Exception:
            failed += 1
            logger.exception(
                "Error processing product %s — continuing",
                product_url,
            )

        if index < len(product_urls) - 1:
            _polite_sleep()

    flush_pending(reason="final")

    logger.info(
        "Vuxen done: success=%d skipped=%d failed=%d products=%d categories=%d csv=%s",
        success,
        skipped,
        failed,
        len(product_urls),
        len(categories),
        csv_path if success else "(none)",
    )


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    scrape_vuxen_catalog()
