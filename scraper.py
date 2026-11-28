"""
Main stock scraper entrypoint.

Stores are selected via env SCRAPE_STORES (comma-separated).
Default: revolutionrace only (cheap for GitHub Actions).

Examples:
  SCRAPE_STORES=revolutionrace
  SCRAPE_STORES=revolutionrace,vuxen
  SCRAPE_STORES=vuxen
"""

from __future__ import annotations

import logging
import os
import sys
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any
from urllib.parse import urlencode

import cloudscraper

from db import upsert_stock_batch
from scrapers.transports.common import RateLimiter, fetch, make_session

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)

# --- RevolutionRace / Elevate constants ------------------------------------

# Shopfront (cookies / product links) vs Apptus Elevate API cluster.
SHOP_URL = "https://www.revolutionrace.se"
API_BASE_URL = "https://wa4bfc9f5.api.esales.apptus.cloud"
STORE_NAME = "RevolutionRace"

LANDING_PAGE_PATH = "/api/storefront/v3/queries/landing-page"
PRODUCT_PAGE_PATH = "/api/storefront/v3/queries/product-page"

# Matches the live storefront bestsellers request (SE / mobile).
DEFAULT_MARKET = "SE"
DEFAULT_LOCALE = "sv-SE"
DEFAULT_TOUCHPOINT = "mobile"
DEFAULT_VIEW_ID = "production"
BESTSELLERS_PAGE_REF = "bestsellers"
# Override with env BESTSELLERS_LIMIT if needed (keeps Actions flexible/cheap).
BESTSELLERS_API_MAX_LIMIT = 600  # Apptus returns 400 for limit > 600
BESTSELLERS_LIMIT = min(
    int(os.environ.get("BESTSELLERS_LIMIT", "600")), BESTSELLERS_API_MAX_LIMIT
)
# Flush DB every N queued rows so a mid-run failure does not lose everything.
DB_FLUSH_EVERY = int(os.environ.get("DB_FLUSH_EVERY", "100"))
PRESENT_CUSTOM = (
    "allcategories|color_name|features_name|fit_name|gender_name|isdead|"
    "labeltext_name|googleanalyticsname|ratingcount|totalcolorcount|"
    "blobtext_name|sustainability|categorybreadcrumb|color|features|fit|"
    "gender|labeltext|blobtext|variant.campaign_id|variant.campaign_type|"
    "variant.campaign_has_conditions|variant.sale_last_days|"
    "variant.sale_last_week|variant.length_variant|variant.new_in"
)
PRESENT_PRICES = "ClubTagPrice|ClubVisiblePrice"

# Browser-like headers required for cross-site Apptus calls from the shop origin.
API_HEADERS = {
    "accept": "*/*",
    "accept-language": "en-US,en;q=0.9,sv;q=0.8",
    "origin": SHOP_URL,
    "referer": f"{SHOP_URL}/",
    "sec-ch-ua": '"Not;A=Brand";v="8", "Chromium";v="150", "Google Chrome";v="150"',
    "sec-ch-ua-mobile": "?0",
    "sec-ch-ua-platform": '"Windows"',
    "sec-fetch-dest": "empty",
    "sec-fetch-mode": "cors",
    "sec-fetch-site": "cross-site",
    "user-agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/150.0.0.0 Safari/537.36"
    ),
}


def _new_elevate_keys() -> tuple[str, str]:
    """Generate fresh Elevate customerKey / sessionKey for this run."""
    return str(uuid.uuid4()), str(uuid.uuid4())


class ScrapeError(RuntimeError):
    """A store run produced no usable result. Makes the process exit 1."""


def _create_session() -> cloudscraper.CloudScraper:
    """Create the HTTP session via the shared transport."""
    return make_session(API_HEADERS)


def _warm_session(session: cloudscraper.CloudScraper) -> None:
    """
    Step 0: Hit the shop homepage to obtain fresh cookies / session tokens.

    Avoids relying on static API keys that expire or get blocked.
    """
    logger.info("Warming session via homepage GET %s", SHOP_URL)
    response = session.get(SHOP_URL, timeout=30)
    response.raise_for_status()
    logger.info(
        "Homepage OK (status=%s, cookies=%d)",
        response.status_code,
        len(session.cookies),
    )


def _elevate_query_params(
    customer_key: str,
    session_key: str,
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Build common Elevate query parameters matching the live SE storefront."""
    params: dict[str, Any] = {
        "market": DEFAULT_MARKET,
        "locale": DEFAULT_LOCALE,
        "customerKey": customer_key,
        "sessionKey": session_key,
        "touchpoint": DEFAULT_TOUCHPOINT,
        "notify": "true",
        "viewId": DEFAULT_VIEW_ID,
        "presentCustom": PRESENT_CUSTOM,
        "presentPrices": PRESENT_PRICES,
    }
    if extra:
        params.update(extra)
    return params


def _request_with_retries(
    session: cloudscraper.CloudScraper,
    method: str,
    url: str,
    *,
    limiter: RateLimiter | None = None,
    **kwargs: Any,
):
    """Thin wrapper kept for call-site stability; see scrapers/transports/common.py."""
    return fetch(session, method, url, limiter=limiter, **kwargs)


def _product_key_from_card(obj: Any) -> str | None:
    """Safely read a product/color key from a product or productGroup card."""
    if not isinstance(obj, dict):
        return None
    key = obj.get("key") or obj.get("productKey")
    if isinstance(key, str) and key:
        return key
    return None


def _extract_bestseller_keys(payload: Any, limit: int) -> list[str]:
    """
    Extract ranked bestsellers from primaryList only (not recommendationLists).

    RevolutionRace returns primaryList.productGroups (one card per bestseller).
    Each group holds color products; product-page requires a color-level key
    (e.g. 10005_2001), so we take the first product key in each group.
    """
    if not isinstance(payload, dict):
        return []

    primary = payload.get("primaryList")
    if not isinstance(primary, dict):
        logger.warning("Bestsellers payload missing primaryList")
        return []

    # Elevate RR shape: productGroups[].products[]
    product_groups = primary.get("productGroups")
    if isinstance(product_groups, list) and product_groups:
        keys: list[str] = []
        seen: set[str] = set()
        for group in product_groups:
            if not isinstance(group, dict):
                continue
            products = group.get("products")
            chosen: str | None = None
            if isinstance(products, list):
                for product in products:
                    chosen = _product_key_from_card(product)
                    if chosen:
                        break
            # Fallback: rarely usable group key (often rejected by product-page).
            if not chosen:
                chosen = _product_key_from_card(group)
            if chosen and chosen not in seen:
                seen.add(chosen)
                keys.append(chosen)
            if len(keys) >= limit:
                break
        return keys

    # Fallback shape used by some Elevate templates.
    products = primary.get("products")
    if not isinstance(products, list):
        logger.warning(
            "Bestsellers primaryList missing productGroups/products arrays"
        )
        return []

    keys = []
    seen = set()
    for product in products:
        key = _product_key_from_card(product)
        if key and key not in seen:
            seen.add(key)
            keys.append(key)
        if len(keys) >= limit:
            break
    return keys


def _sum_stock_from_variants(variants: Any) -> int | None:
    """Sum stockNumber across variants; return None if nothing usable found."""
    if not isinstance(variants, list) or not variants:
        return None

    total = 0
    found_numeric = False
    for variant in variants:
        if not isinstance(variant, dict):
            continue

        stock = variant.get("stockNumber")
        if isinstance(stock, (int, float)):
            total += int(stock)
            found_numeric = True
            continue

        # Fallback: availability[] entries (online / store channels).
        availability = variant.get("availability")
        if isinstance(availability, list):
            channel_found = False
            for entry in availability:
                if not isinstance(entry, dict):
                    continue
                entry_stock = entry.get("stockNumber")
                if isinstance(entry_stock, (int, float)):
                    total += int(entry_stock)
                    found_numeric = True
                    channel_found = True
            if channel_found:
                continue

        # Last resort: boolean inStock -> 1 / 0 contribution.
        if "inStock" in variant:
            total += 1 if variant.get("inStock") else 0
            found_numeric = True

    return total if found_numeric else None


def _pick_product(products: list[Any], product_key: str | None) -> dict[str, Any] | None:
    """Prefer the product whose key matches product_key; else first product dict."""
    matched: dict[str, Any] | None = None
    first: dict[str, Any] | None = None
    for product in products:
        if not isinstance(product, dict):
            continue
        if first is None:
            first = product
        key = product.get("key") or product.get("productKey")
        if product_key and key == product_key:
            matched = product
            break
    return matched or first


def _extract_stock_level(
    product_payload: Any,
    product_key: str | None = None,
) -> int | None:
    """
    Safely extract an aggregate stock level from a product-page response.

    RevolutionRace nests stock under:
      productGroup.products[].variants[].stockNumber
    """
    if not isinstance(product_payload, dict):
        return None

    product_group = product_payload.get("productGroup")
    if not isinstance(product_group, dict):
        return None

    # Direct group-level stock (uncommon for RR, but cheap to check).
    group_stock = product_group.get("stockNumber")
    if isinstance(group_stock, (int, float)):
        return int(group_stock)

    # Actual RR shape: products[] inside productGroup.
    products = product_group.get("products")
    if isinstance(products, list) and products:
        product = _pick_product(products, product_key)
        if product is not None:
            product_stock = product.get("stockNumber")
            if isinstance(product_stock, (int, float)):
                return int(product_stock)

            summed = _sum_stock_from_variants(product.get("variants"))
            if summed is not None:
                return summed

            if "inStock" in product:
                return 1 if product.get("inStock") else 0

    # Legacy / alternate shape: variants directly on productGroup.
    summed = _sum_stock_from_variants(product_group.get("variants"))
    if summed is not None:
        return summed

    if "inStock" in product_group:
        return 1 if product_group.get("inStock") else 0

    return None


def _coerce_price(value: Any) -> float | None:
    """Normalize Elevate price fields (float or {min,max} dict) to a float."""
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, dict):
        for key in ("min", "max", "value", "amount"):
            raw = value.get(key)
            if isinstance(raw, (int, float)):
                return float(raw)
    return None


def _price_from_prices_list(prices: Any) -> float | None:
    """
    Pull ClubVisiblePrice / selling-like entries from Elevate prices[].

    presentPrices=ClubTagPrice|ClubVisiblePrice may populate this list;
    ClubVisiblePrice is the customer-facing price after discount.
    """
    if not isinstance(prices, list):
        return None

    preferred_ids = {
        "clubvisibleprice",
        "visibleprice",
        "sellingprice",
        "saleprice",
    }
    fallback: float | None = None

    for entry in prices:
        if not isinstance(entry, dict):
            continue
        price_id = str(
            entry.get("id")
            or entry.get("priceId")
            or entry.get("type")
            or entry.get("name")
            or ""
        ).lower()
        amount = _coerce_price(
            entry.get("price")
            or entry.get("sellingPrice")
            or entry.get("value")
            or entry.get("amount")
            or entry
        )
        if amount is None:
            continue
        if price_id in preferred_ids or "visible" in price_id or "selling" in price_id:
            return amount
        if "tag" in price_id or "list" in price_id:
            # Catalogue / pre-discount — keep only as last resort.
            if fallback is None:
                fallback = amount
            continue
        if fallback is None:
            fallback = amount

    return fallback


def _extract_price_after_discount(
    product_payload: Any,
    product_key: str | None = None,
) -> float | None:
    """
    Extract customer-facing sale price after discount.

    Priority:
      1. product.sellingPrice (Elevate sale price; listPrice is pre-discount)
      2. variant.sellingPrice
      3. prices[] entry ClubVisiblePrice (when presentPrices is requested)
      4. productGroup.sellingPrice
    """
    if not isinstance(product_payload, dict):
        return None

    product_group = product_payload.get("productGroup")
    if not isinstance(product_group, dict):
        return None

    products = product_group.get("products")
    if isinstance(products, list) and products:
        product = _pick_product(products, product_key)
        if product is not None:
            price = _coerce_price(product.get("sellingPrice"))
            if price is not None:
                return price

            price = _price_from_prices_list(product.get("prices"))
            if price is not None:
                return price

            variants = product.get("variants")
            if isinstance(variants, list):
                for variant in variants:
                    if not isinstance(variant, dict):
                        continue
                    price = _coerce_price(variant.get("sellingPrice"))
                    if price is not None:
                        return price
                    price = _price_from_prices_list(variant.get("prices"))
                    if price is not None:
                        return price

    price = _coerce_price(product_group.get("sellingPrice"))
    if price is not None:
        return price

    return _price_from_prices_list(product_group.get("prices"))


def _extract_product_url(product_payload: Any, product_key: str) -> str:
    """Build a product URL from API fields, with a stable fallback."""
    if isinstance(product_payload, dict):
        product_group = product_payload.get("productGroup")
        if isinstance(product_group, dict):
            products = product_group.get("products")
            product: dict[str, Any] | None = None
            if isinstance(products, list) and products:
                product = _pick_product(products, product_key)

            candidates = [product, product_group]
            for obj in candidates:
                if not isinstance(obj, dict):
                    continue
                link = obj.get("link") or obj.get("url")
                info = obj.get("info")
                if not link and isinstance(info, dict):
                    link = info.get("link") or info.get("uri")
                if isinstance(link, str) and link:
                    if link.startswith("http"):
                        return link
                    return f"{SHOP_URL}{link if link.startswith('/') else '/' + link}"

    return f"{SHOP_URL}/p/{product_key}"


def fetch_bestsellers_product_ids(
    session: cloudscraper.CloudScraper,
    customer_key: str,
    session_key: str,
    *,
    limiter: RateLimiter | None = None,
) -> list[str]:
    """
    Step 1: GET Apptus landing-page bestsellers and return unique product IDs.

    Uses the esales.apptus.cloud cluster (same request shape as the live site).
    """
    params = _elevate_query_params(
        customer_key,
        session_key,
        {
            "pageReference": BESTSELLERS_PAGE_REF,
            "limit": BESTSELLERS_LIMIT,
            "f.onlyInStock": "false",
        },
    )
    url = f"{API_BASE_URL}{LANDING_PAGE_PATH}?{urlencode(params)}"
    logger.info(
        "Fetching bestsellers from Apptus landing-page (limit=%s)",
        BESTSELLERS_LIMIT,
    )

    response = _request_with_retries(session, "GET", url, limiter=limiter)

    try:
        payload = response.json()
    except ValueError:
        logger.error("Bestsellers response was not valid JSON")
        return []

    product_ids = _extract_bestseller_keys(payload, BESTSELLERS_LIMIT)
    logger.info(
        "Bestsellers from primaryList: %d (limit=%d)",
        len(product_ids),
        BESTSELLERS_LIMIT,
    )
    if len(product_ids) < BESTSELLERS_LIMIT:
        logger.warning(
            "primaryList returned fewer products than limit (%d < %d)",
            len(product_ids),
            BESTSELLERS_LIMIT,
        )
    return product_ids


def fetch_product_stock(
    session: cloudscraper.CloudScraper,
    product_key: str,
    customer_key: str,
    session_key: str,
    *,
    limiter: RateLimiter | None = None,
) -> tuple[int | None, str, float | None]:
    """
    Step 2: POST product-page for one productKey.

    Returns (stock_level, product_url, price_after_discount).
    Payload matches Elevate optional includes: {"productGroup":{"include":true}}.
    """
    params = _elevate_query_params(
        customer_key,
        session_key,
        {"productKey": product_key},
    )
    url = f"{API_BASE_URL}{PRODUCT_PAGE_PATH}?{urlencode(params)}"
    body = {"productGroup": {"include": True}}

    response = _request_with_retries(session, "POST", url, limiter=limiter, json=body)

    try:
        payload = response.json()
    except ValueError:
        logger.warning("Non-JSON product-page response for productKey=%s", product_key)
        return None, _extract_product_url({}, product_key), None

    stock = _extract_stock_level(payload, product_key=product_key)
    price = _extract_price_after_discount(payload, product_key=product_key)
    product_url = _extract_product_url(payload, product_key)
    return stock, product_url, price


_RR_WORKERS = max(1, int(os.environ.get("SCRAPE_WORKERS", "2")))
_RR_MIN_INTERVAL = float(os.environ.get("SCRAPE_MIN_INTERVAL", "2.0"))
_thread_local = threading.local()


def _worker_session(base: cloudscraper.CloudScraper) -> cloudscraper.CloudScraper:
    """One session per pool thread, seeded with the warmed cookies."""
    session = getattr(_thread_local, "session", None)
    if session is None:
        session = _create_session()
        session.cookies.update(base.cookies)
        _thread_local.session = session
    return session


def scrape_revolutionrace() -> dict[str, int]:
    """
    Scrape RevolutionRace bestsellers and upsert stock into Supabase.

    Product detail requests run on a small thread pool; a shared RateLimiter
    caps the request-start rate. Raises ScrapeError if nothing was stored.
    """
    logger.info(
        "Starting RevolutionRace scrape (workers=%d, min_interval=%.1fs)",
        _RR_WORKERS,
        _RR_MIN_INTERVAL,
    )
    session = _create_session()
    try:
        _warm_session(session)
    except Exception as exc:
        raise ScrapeError(f"RevolutionRace: session warm-up failed: {exc}") from exc

    customer_key, session_key = _new_elevate_keys()
    limiter = RateLimiter(_RR_MIN_INTERVAL)

    try:
        product_ids = fetch_bestsellers_product_ids(
            session, customer_key, session_key, limiter=limiter
        )
    except Exception as exc:
        raise ScrapeError(f"RevolutionRace: bestsellers fetch failed: {exc}") from exc
    if not product_ids:
        raise ScrapeError("RevolutionRace: no product IDs in bestsellers response")

    stats = {"candidates": len(product_ids), "stored": 0, "skipped": 0, "failed": 0}
    pending_rows: list[dict] = []

    def flush_pending(*, reason: str) -> None:
        nonlocal pending_rows
        if not pending_rows:
            return
        try:
            result = upsert_stock_batch(pending_rows)
            stats["stored"] += int(result.get("upserted", len(pending_rows)))
            logger.info(
                "RevolutionRace DB flush (%s): upserted=%s history=%s rows=%d",
                reason,
                result.get("upserted"),
                result.get("history_written"),
                len(pending_rows),
            )
        except Exception:
            stats["failed"] += len(pending_rows)
            logger.exception("Failed bulk upsert for RevolutionRace (%s)", reason)
        pending_rows = []

    def _fetch_one(product_key: str):
        return fetch_product_stock(
            _worker_session(session),
            product_key,
            customer_key,
            session_key,
            limiter=limiter,
        )

    with ThreadPoolExecutor(max_workers=_RR_WORKERS) as pool:
        futures = {pool.submit(_fetch_one, key): key for key in product_ids}
        for done, future in enumerate(as_completed(futures), start=1):
            product_key = futures[future]
            try:
                stock, product_url, price = future.result()
            except Exception:
                stats["failed"] += 1
                logger.exception("Error processing productKey=%s — continuing", product_key)
                continue

            if stock is None:
                logger.warning("Missing stock fields for productKey=%s — skipping", product_key)
                stats["skipped"] += 1
                continue
            if price is None:
                logger.warning(
                    "Missing sellingPrice for productKey=%s — saving stock without price",
                    product_key,
                )
            pending_rows.append(
                {
                    "sku": product_key,
                    "store_name": STORE_NAME,
                    "url": product_url,
                    "stock_level": stock,
                    "price_after_discount": price,
                }
            )
            logger.info(
                "Queued %s stock=%s price=%s (%d/%d)",
                product_key,
                stock,
                price,
                done,
                len(product_ids),
            )
            if len(pending_rows) >= DB_FLUSH_EVERY:
                flush_pending(reason="chunk")

    flush_pending(reason="final")
    logger.info("RevolutionRace done: %s", stats)

    if stats["stored"] == 0:
        raise ScrapeError(
            f"RevolutionRace: 0 products stored (candidates={stats['candidates']}, "
            f"failed={stats['failed']}, skipped={stats['skipped']})"
        )
    return stats


def scrape_rugvista() -> None:
    """Placeholder for future Rugvista stock scraper. Fails so it cannot look green."""
    raise ScrapeError("Rugvista: not implemented yet")


def scrape_vuxen() -> None:
    """Scrape Vuxen.se bestsellers-per-category into Supabase + CSV."""
    from vuxen import scrape_vuxen_catalog

    scrape_vuxen_catalog()


def _enabled_stores() -> set[str]:
    """
    Parse SCRAPE_STORES env (comma-separated).

    Default is revolutionrace only so scheduled GitHub Actions stays cheap.
    """
    raw = os.environ.get("SCRAPE_STORES", "revolutionrace").strip().lower()
    if not raw:
        return {"revolutionrace"}
    return {part.strip() for part in raw.split(",") if part.strip()}


KNOWN_STORES = {
    "revolutionrace": scrape_revolutionrace,
    "rugvista": scrape_rugvista,
    "vuxen": scrape_vuxen,
}


def main() -> None:
    """Run configured store scrapers (see SCRAPE_STORES). Exits 1 if any store fails."""
    stores = _enabled_stores()
    logger.info("Enabled stores: %s", ", ".join(sorted(stores)) or "(none)")

    failures: list[str] = []
    for name in sorted(stores - set(KNOWN_STORES)):
        logger.error("Unknown store in SCRAPE_STORES: %r", name)
        failures.append(name)

    for name in sorted(stores & set(KNOWN_STORES)):
        try:
            KNOWN_STORES[name]()
        except ScrapeError as exc:
            logger.error("Store %s FAILED: %s", name, exc)
            failures.append(name)
        except Exception:
            logger.exception("Store %s FAILED with unexpected error", name)
            failures.append(name)

    if failures:
        logger.error("Failed stores: %s", ", ".join(failures))
        sys.exit(1)
    logger.info("All enabled stores completed")


if __name__ == "__main__":
    main()
