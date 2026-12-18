# Stock Scraper

Automated e-commerce inventory tracking. Continuously pulls product stock, price and availability data from online stores, normalises it, and upserts it to a Supabase/Postgres database as a time-series of inventory changes.

## What it does

- **Scrapes live storefronts** (RevolutionRace via its shopfront/Apptus API, Vuxen.se via category listings + product XHR) with fresh-cookie session handling and anti-blocking patterns
- **Tracks changes over time** — delta storage so one scrape run does a handful of DB round-trips instead of one per SKU
- **Stores to Postgres/Supabase** via a batch upsert RPC (`upsert_stock_batch(jsonb)`)
- Produces sales-intelligence signals from raw scraped data (e.g. `visualize.py` for plotting stock history)

## Layout

| File | Purpose |
|------|---------|
| `scraper.py` | Main entrypoint — store selection via `SCRAPE_STORES` env var |
| `vuxen.py` | Vuxen.se scraper (popularity-sorted category discovery → product JSON) |
| `db.py` | Database layer: batch upsert, delta storage |
| `visualize.py` | Plot stock/price history from Supabase |
| `verify_supabase.py` | Schema/RPC/data verification script |
| `schema.sql`, `migrate_*.sql` | Database schema and migrations |
| `.github/workflows/*.yml` | Scheduled CI runs (GitHub Actions) |

## Usage

```bash
pip install -r requirements.txt

# configure
cp .env.example .env   # fill in SUPABASE_URL and SUPABASE_KEY

# run one store, or several
SCRAPE_STORES=revolutionrace python scraper.py
SCRAPE_STORES=revolutionrace,vuxen python scraper.py
```

## Notes

- Sensitive config lives in environment variables / GitHub Actions secrets — never commit a real `.env`.
- Some storefront APIs reject very large pagination limits (verified experimentally: Apptus landing-page API returns 400 above `limit=600`).
