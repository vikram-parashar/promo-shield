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

# Model
MODEL_NAME = f"{GOLD}.promo_abuse_model"
MODEL_ALIAS = "champion"
EXPERIMENT_NAME = "promo-shield-exp"
LABEL_MATURITY_DAYS = 10                  # newer checkouts have no settled label yet
USE_LLM_REASONS = False                   # True: rewrite template reasons with ai_query
LLM_ENDPOINT = "databricks-meta-llama-3-3-70b-instruct"

# App, job and simulation
APP_NAME = "promo-shield-ops"
PIPELINE_NAME = "promo-shield-pipeline"
JOB_NAME = "promo-shield-refresh"
LOCAL_TZ = "Asia/Kolkata"
N_USERS, N_RESTAURANTS, HISTORY_DAYS, HISTORY_CHECKOUTS, SEED = 30_000, 800, 90, 500_000, 42
LIVE_CHECKOUTS_PER_SEC = 3


def pg_connect(host=None, endpoint=None, autocommit=True):
    """Open Lakebase Postgres with a fresh OAuth token. PG_DSN overrides for local tests."""
    import psycopg
    if os.environ.get("PG_DSN"):
        return psycopg.connect(os.environ["PG_DSN"], autocommit=autocommit)
    from databricks.sdk import WorkspaceClient
    w = WorkspaceClient()
    token = w.postgres.generate_database_credential(endpoint=endpoint or ENDPOINT_NAME).token
    user = os.environ.get("DATABRICKS_CLIENT_ID") or w.current_user.me().user_name
    return psycopg.connect(host=host or PGHOST, dbname=PGDATABASE, user=user, password=token,
                           sslmode="require", autocommit=autocommit)
