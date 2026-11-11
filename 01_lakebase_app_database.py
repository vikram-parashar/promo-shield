# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01 · Lakebase: schema, checkout guard, history, live traffic

# COMMAND ----------

# MAGIC %pip install -q "psycopg[binary]>=3.2" "databricks-sdk>=0.81.0"
# MAGIC %restart_python

# COMMAND ----------

import pandas as pd
import features, simulator
from config import *

def sql(query, params=None):
    with pg_connect() as conn, conn.cursor() as cur:
        cur.execute(query, params)
        if cur.description:
            return pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1 · Tables, guard and the online feature function
# MAGIC The feature function is generated from `features.py`, the same SQL the gold layer runs.

# COMMAND ----------


with pg_connect() as conn:
    conn.execute(open("lakebase.sql").read())
    conn.execute(features.online_function_sql())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2 · Load history (this REPLACES existing data)
# MAGIC After a re-seed, run notebook 02 with `full_reset = yes` and do a full refresh of the pipeline.

# COMMAND ----------

dbutils.widgets.dropdown("seed", "no", ["no", "yes"])
if dbutils.widgets.get("seed") == "yes" or sql("SELECT count(*) AS n FROM users").n[0] == 0:
    simulator.seed_database(pg_connect, N_USERS, N_RESTAURANTS, HISTORY_DAYS, HISTORY_CHECKOUTS, SEED)
display(sql("SELECT scenario, count(*) FROM sim.ground_truth GROUP BY 1 ORDER BY 2 DESC"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3 · The guard, live: six accounts, one phone, one welcome code

# COMMAND ----------

stream = simulator.Streamer(pg_connect)
with pg_connect() as conn:
    results = stream.referral_ring(conn)
display(pd.DataFrame(results).astype(str))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4 · Background traffic (interrupt to stop)

# COMMAND ----------

stream.run(seconds=600, per_second=LIVE_CHECKOUTS_PER_SEC)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5 · Grant the app's service principal access (run after the app exists)

# COMMAND ----------

from databricks.sdk import WorkspaceClient
app_id = WorkspaceClient().apps.get(APP_NAME).service_principal_client_id
with pg_connect() as conn:
    conn.execute("CREATE EXTENSION IF NOT EXISTS databricks_auth")
    if not conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (app_id,)).fetchone():
        conn.execute("SELECT databricks_create_role(%s, 'SERVICE_PRINCIPAL')", (app_id,))
    for stmt in [
        'GRANT CONNECT ON DATABASE {db} TO "{r}"',
        'GRANT USAGE ON SCHEMA public, risk, sim, serving TO "{r}"',
        'GRANT SELECT, INSERT ON users, restaurants, promos, checkouts, order_events, zone_supply_snapshots TO "{r}"',
        'GRANT SELECT ON ALL TABLES IN SCHEMA sim, serving TO "{r}"',
        'GRANT SELECT, INSERT ON risk.checkout_decisions, risk.case_reviews, risk.account_reviews TO "{r}"',
        'GRANT SELECT, INSERT, DELETE ON risk.entity_blocklist TO "{r}"',
        'GRANT SELECT, UPDATE ON risk.rules TO "{r}"',
    ]:
        conn.execute(stmt.format(db=PGDATABASE, r=app_id))
