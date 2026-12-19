# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Lakebase: Promo-Shield live checkout database
# MAGIC Apply `lakebase.sql`, seed from the UC Volume CSV via Spark, test the guard, stream checkouts, and grant app roles.

# COMMAND ----------

# MAGIC %pip install -q "psycopg[binary]>=3.2" "databricks-sdk>=0.81.0"
# MAGIC %restart_python

# COMMAND ----------

from config import *
import simulator, pandas as pd

def sql(query, params=None):
    with pg_connect() as conn:
        return pd.read_sql(query, conn, params=params)

print("Lakebase host:", PGHOST)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1 · Create tables and guard functions
# MAGIC Execute `lakebase.sql` to create `public`, `risk`, `sim`, and `serving` objects.

# COMMAND ----------

with pg_connect() as conn:
    conn.execute(open("lakebase.sql").read())
sql("SELECT table_schema, table_name FROM information_schema.tables "
    "WHERE table_schema IN ('public','risk','sim','serving') ORDER BY 1, 2")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2 · Seed Lakebase from UC Volume CSV
# MAGIC Read the Kaggle dataset via Spark (`read_kaggle_spark`) and bulk-load into Postgres with `COPY`.

# COMMAND ----------

simulator.seed_from_kaggle(spark, pg_connect, path=KAGGLE_CSV_PATH, n_zones=N_ZONES, max_rows=KAGGLE_MAX_ROWS)
sql("SELECT status, count(*) AS txns, round(sum(amount)) AS total_amount FROM transactions GROUP BY 1")

# COMMAND ----------

sql("SELECT user_id, customer_age, customer_location, account_age_days, status "
    "FROM users WHERE user_id IN (%s, %s)", (DEMO_USER_1, DEMO_USER_2))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3 · Test the checkout guard
# MAGIC Verify `risk.authorize_checkout()` returns `ALLOW`, `CAP_PROMO`, `DROP_FREE_DELIVERY`, or `STEP_UP`.

# COMMAND ----------

sql("SELECT * FROM risk.authorize_checkout(%s::text, %s::text, 650, 'FIRST100', 'D0000001', false)",
    (DEMO_USER_1, DEMO_SURGE_ZONE))

# COMMAND ----------

sql("SELECT * FROM risk.authorize_checkout(%s::text, %s::text, 2500, 'REF500', 'D9999999', true)",
    (DEMO_USER_1, DEMO_SURGE_ZONE))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4 · Stream checkouts and abuse scenes
# MAGIC Replay Volume rows through the guard, inject an abuse checkout + complaint, or run background traffic.

# COMMAND ----------

s = simulator.Streamer(pg_connect, spark=spark, tps=LIVE_CHECKOUTS_PER_SEC, seed=SEED)
s.load_world(path=KAGGLE_CSV_PATH, max_rows=KAGGLE_MAX_ROWS or 50_000)

# COMMAND ----------

ids = s.inject(user_id=DEMO_USER_1, zone_id=DEMO_SURGE_ZONE, amount=2200.0, with_complaint=True)
sql("""SELECT t.txn_id, t.zone_id, t.amount, t.status, d.decision, d.reasons, d.latency_ms
       FROM transactions t JOIN risk.promo_decisions d ON d.txn_id = t.txn_id
       WHERE t.txn_id = ANY(%s) ORDER BY t.txn_ts""", (ids,))

# COMMAND ----------

s.run(minutes=30)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5 · Grant Lakebase access to the Ops app
# MAGIC Create the Databricks App service principal role and grant schema/table privileges.

# COMMAND ----------

from databricks.sdk import WorkspaceClient
app_id = WorkspaceClient().apps.get(APP_NAME).service_principal_client_id
with pg_connect() as conn:
    conn.execute("CREATE EXTENSION IF NOT EXISTS databricks_auth")
    try:
        conn.execute("SELECT databricks_create_role(%s, 'SERVICE_PRINCIPAL')", (app_id,))
    except Exception as e:
        print("role exists:", str(e).splitlines()[0])
    for stmt in [
        'GRANT CONNECT ON DATABASE {db} TO "{r}"',
        'GRANT USAGE ON SCHEMA public, risk, sim, serving TO "{r}"',
        'GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA public, sim TO "{r}"',
        'GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA risk TO "{r}"',
        'GRANT USAGE ON ALL SEQUENCES IN SCHEMA risk TO "{r}"',
        'GRANT SELECT ON ALL TABLES IN SCHEMA serving TO "{r}"',
    ]:
        conn.execute(stmt.format(db=PGDATABASE, r=app_id))
print("App role ready:", app_id)
