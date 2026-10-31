"""Every name and setting lives here. Fill in the two values marked <-- PASTE."""
import os

# Lakehouse (Unity Catalog)
CATALOG = "workspace"
BRONZE = f"{CATALOG}.promo_shield_bronze"
SILVER = f"{CATALOG}.promo_shield_silver"
GOLD = f"{CATALOG}.promo_shield_gold"

# Lakebase (managed Postgres)
PGHOST = os.environ.get("PGHOST_LAKEBASE", "ep-lingering-term-d8ohiwv0.database.us-east-2.cloud.databricks.com")                 # <-- PASTE
ENDPOINT_NAME = os.environ.get("LAKEBASE_ENDPOINT", "projects/promoshield/branches/production/endpoints/primary")    # <-- PASTE
PGDATABASE = "databricks_postgres"
LAKEBASE_CATALOG = "promo_shield_db"      # Lakebase registered in Unity Catalog (read only)

# Change data capture: table -> primary key
CDC_TABLES = {
    "public.users": "user_id",
    "public.restaurants": "restaurant_id",
    "public.promos": "promo_code",
    "public.checkouts": "checkout_id",
    "public.order_events": "event_id",
    "public.zone_supply_snapshots": "snapshot_id",
    "risk.checkout_decisions": "checkout_id",
    "risk.case_reviews": "checkout_id",
    "sim.ground_truth": "checkout_id",
}
CDC_SOURCE = "uc_catalog"                 # or "psycopg"
CDC_OVERLAP_MINUTES = 10                  # re-read window that catches late commits

