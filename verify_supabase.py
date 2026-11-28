import os
from supabase import create_client

url = os.environ["SUPABASE_URL"]
key = os.environ["SUPABASE_KEY"]
print("url host:", url.replace("https://", "").split(".")[0])
c = create_client(url, key)

# 1. Tables reachable + counts
for t in ("product_stock_current", "product_stock_history"):
    try:
        c.table(t).select("id").limit(1).execute()
        print(f"table {t}: OK (reachable)")
    except Exception as e:
        print(f"table {t}: ERROR {e}")

try:
    r = c.table("product_stock_current").select("sku").execute()
    print("current rows:", len(r.data))
except Exception as e:
    print("current count ERROR:", e)

try:
    r = c.table("product_stock_history").select("id").execute()
    print("history rows:", len(r.data))
except Exception as e:
    print("history count ERROR:", e)

# 2. RPC exists + callable with empty batch
try:
    r = c.rpc("upsert_stock_batch", {"items": []}).execute()
    print("RPC upsert_stock_batch: OK ->", r.data)
except Exception as e:
    print("RPC ERROR:", e)

# 3. Sample current data
try:
    r = c.table("product_stock_current").select(
        "sku,store_name,stock_level,price_after_discount,last_checked"
    ).limit(5).execute()
    for row in r.data:
        print("sample:", row["store_name"], row["sku"],
              "stock=", row["stock_level"], "price=", row["price_after_discount"])
except Exception as e:
    print("sample ERROR:", e)