# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Lakebase: Promo-Shield live checkout database
# MAGIC Create Postgres schemas and guard functions, load history, test promo/surge decisions, and grant app access.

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
# MAGIC Apply `lakebase.sql` to create `public`, `risk`, and `sim` objects for Promo-Shield.

# COMMAND ----------

with pg_connect() as conn:
    conn.execute(open("lakebase.sql").read())
sql("SELECT table_schema, table_name FROM information_schema.tables "
    "WHERE table_schema IN ('public','risk','sim') ORDER BY 1, 2")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2 · Seed historical checkouts
# MAGIC Bulk-load 30 days of users, zones, devices, checkouts, and promo redemptions via `COPY`.

# COMMAND ----------

simulator.seed_database(pg_connect, n_users=N_USERS, n_zones=N_ZONES, days=HISTORY_DAYS,
                        target_checkouts=HISTORY_CHECKOUTS, seed=SEED)
sql("SELECT status, count(*) AS checkouts, round(sum(cart_value)) AS rupees FROM checkouts GROUP BY 1")

# COMMAND ----------

sql("SELECT user_id, full_name, email, city FROM users WHERE user_id IN (%s, %s)",
    (DEMO_FARMER_USER, DEMO_USER_2))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3 · Test the checkout guard
# MAGIC Verify `risk.authorize_checkout()` returns `ALLOW`, `CAP_PROMO`, `DROP_FREE_DELIVERY`, or `STEP_UP`.

# COMMAND ----------

# Normal checkout from a known user and zone
sql("SELECT * FROM risk.authorize_checkout(%s::text, %s::text, 650, 'FIRST100', 'DEV-0001')",
    (DEMO_FARMER_USER, DEMO_SURGE_ZONE))

# High-value promo attempt from an unseen device
sql("SELECT * FROM risk.authorize_checkout(%s::text, %s::text, 2500, 'REF500', 'NEW-DEV-999')",
    (DEMO_FARMER_USER, DEMO_SURGE_ZONE))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4 · Live traffic and abuse scenes
# MAGIC Inject referral-farming, basket-gaming, and surge incidents, or run background traffic.

# COMMAND ----------

s = simulator.Streamer(pg_connect, tps=LIVE_CHECKOUTS_PER_SEC, incidents_per_min=LIVE_ABUSE_PER_MIN)
s.load_world()
FARMER_RING = [str(u) for u in s.w.farmer_users[:5]]

# COMMAND ----------

# Inject multi-account referral farming and complaint
ids = s.inject("referral_farming", user_id=DEMO_FARMER_USER, with_complaint=True)
sql("""SELECT c.checkout_id, c.zone_id, c.cart_value, c.status, d.decision, d.reasons, d.latency_ms
       FROM checkouts c JOIN risk.promo_decisions d ON d.checkout_id = c.checkout_id
       WHERE c.checkout_id = ANY(%s) ORDER BY c.created_at""", (ids,))

# COMMAND ----------

# Inject basket-gaming complaint for later AI labeling
s.inject("basket_gaming", user_id=DEMO_USER_2, zone_id=DEMO_SURGE_ZONE, cart_value=520,
         with_complaint=True, message="added 2 cheap items to hit free delivery and promo got dropped")

# COMMAND ----------

# Inject surge checkout against a high-pressure zone
s.checkout(DEMO_USER_2, DEMO_SURGE_ZONE, 900, promo_code="SAVE200")

# COMMAND ----------

# Stream live checkouts until interrupted
s.run(minutes=30)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5 · Grant Lakebase access to the Ops app
# MAGIC Create the app's service principal role and grant table/schema privileges including `serving`.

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
