import os

# Unity Catalog catalog for medallion tables
CATALOG = "workspace"
# Raw CDC landing tables from Postgres
BRONZE = f"{CATALOG}.promo_shield_bronze"
# Cleaned checkouts and AI review notes
SILVER = f"{CATALOG}.promo_shield_silver"
# Point-in-time features, scores, and Genie tables
GOLD = f"{CATALOG}.promo_shield_gold"

# Managed Postgres project name for Lakebase
LAKEBASE_PROJECT = "promo-shield"
# Lakebase Postgres host pasted from Connect settings
PGHOST = "<paste-host>"
# Lakebase branch compute endpoint resource name
ENDPOINT_NAME = "<paste-endpoint-name>"
# Default Lakebase Postgres database name
PGDATABASE = "databricks_postgres"
# Read-only Unity Catalog mirror of Postgres
LAKEBASE_CATALOG = "promo_shield_db"

# Postgres tables synced into Bronze via CDC
CDC_TABLES = [
    "users", "devices", "zones", "transactions", "complaints",
    "risk.promo_decisions",
    "risk.case_reviews",
    "sim.fraud_truth",
]
# CDC read mode: uc_catalog or psycopg
CDC_SOURCE = "uc_catalog"
# Polling interval for live CDC loop
CDC_EVERY_SECONDS = 30

# Foundation model endpoint used for explanations
LLM_ENDPOINT = "databricks-meta-llama-3-3-70b-instruct"
# Cap on rows explained per batch run
MAX_AI_REASONS = 100
# Registered model path in Unity Catalog
MODEL_NAME = f"{GOLD}.promo_abuse_model"
# Alias pointing to active production model
MODEL_ALIAS = "champion"
# MLflow experiment name
EXPERIMENT_NAME = "promo-shield-abuse-model"
# Feature columns produced in gold.checkout_features
FEATURES = [
    "device_users_7d",
    "device_users_30d",
    "device_prior_first_order_redemptions",
    "account_age_mins",
    "promo_checkout_ratio",
    "referral_redemptions_count",
    "ip_subnet_accounts_7d",
    "address_fanout_30d",
    "shipping_ne_billing_flag",
    "checkout_attempts_5m",
    "checkout_attempts_1h",
    "promo_retry_fail_ratio",
    "cart_minus_promo_threshold",
    "cart_minus_free_delivery_threshold",
    "filler_item_ratio_2m",
    "hist_cart_abandoned_rate",
    "hist_order_cancelled_rate",
    "hist_clawback_rate",
    "margin_leakage_ratio",
    "payment_method_age_days",
    "orders_per_rider_ratio",
    "rider_ratio_delta_15m",
    "txn_hour",
    "is_peak_meal_window",
    "weather_factor",
    "surge_multiplier",
]
# Primary training label column
LABEL_COL = "is_fraudulent"
# Hours before orders are mature enough to label
MATURITY_WINDOW_HOURS = 48

# Gold tables synced back into Lakebase serving schemas
SERVE = {
    f"{GOLD}.promo_account_risk": "serving.promo_account_risk",
    f"{GOLD}.zone_surge_state": "serving.zone_surge_state",
    f"{GOLD}.flagged_checkouts": "serving.flagged_checkouts",
}
# Primary keys used for serving table sync
SERVE_KEYS = {
    "serving.promo_account_risk": "user_id",
    "serving.zone_surge_state": "zone_id",
    "serving.flagged_checkouts": "txn_id",
}
# Sync mechanism: synced_tables or direct_write
SERVE_MODE = "synced_tables"

# Databricks App name
APP_NAME = "promo-shield-ops"
# Lakeflow pipeline name
PIPELINE_NAME = "promo-shield-pipeline"
# Scheduled refresh job name
JOB_NAME = "promo-shield-refresh"
# Kaggle CSV path in a Unity Catalog Volume
KAGGLE_CSV_PATH = os.environ.get(
    "KAGGLE_CSV_PATH",
    "/Volumes/workspace/promo_shield/raw/fraudulent_ecommerce_transactions.csv",
)
# Spark CSV reader options for the Volume file
SPARK_CSV_OPTIONS = {"header": "true", "inferSchema": "true"}
# Optional row cap for dev runs; None reads all rows
KAGGLE_MAX_ROWS = None
# Zone count and live simulator rates
N_ZONES, SEED = 120, 42
LIVE_CHECKOUTS_PER_SEC, LIVE_ABUSE_PER_MIN = 8, 1.5
# Demo entities for UI walkthroughs
DEMO_USER_1, DEMO_USER_2 = "U0001234", "U0002222"
DEMO_SURGE_ZONE = "Z0042"


# Read the Kaggle CSV from Unity Catalog Volume via Spark
def read_kaggle_spark(spark, path: str = KAGGLE_CSV_PATH, max_rows: int | None = KAGGLE_MAX_ROWS):
    df = spark.read.options(**SPARK_CSV_OPTIONS).csv(path)
    return df.limit(max_rows) if max_rows is not None else df


# Open a Postgres connection using local DSN or Databricks OAuth token
def pg_connect(host: str = None, endpoint: str = None, autocommit: bool = True):
    import psycopg
    if os.environ.get("PG_DSN"):
        return psycopg.connect(os.environ["PG_DSN"], autocommit=autocommit)
    from databricks.sdk import WorkspaceClient
    w = WorkspaceClient()
    token = w.postgres.generate_database_credential(endpoint=endpoint or ENDPOINT_NAME).token
    user = os.environ.get("DATABRICKS_CLIENT_ID") or w.current_user.me().user_name
    return psycopg.connect(
        host=host or PGHOST,
        dbname=PGDATABASE,
        user=user,
        password=token,
        sslmode="require",
        autocommit=autocommit,
    )
