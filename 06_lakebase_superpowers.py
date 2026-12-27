# Databricks notebook source
# MAGIC %md
# MAGIC # 06 · Test a rule change on a database branch
# MAGIC Lakebase > your project > Branches > Create branch from production. Paste its host and endpoint into the widgets.

# COMMAND ----------

# MAGIC %pip install -q "psycopg[binary]>=3.2" "databricks-sdk>=0.81.0"
# MAGIC %restart_python

# COMMAND ----------

import pandas as pd
from config import *

dbutils.widgets.text("branch_host", "")
dbutils.widgets.text("branch_endpoint", "")
host, endpoint = dbutils.widgets.get("branch_host"), dbutils.widgets.get("branch_endpoint")
assert host and endpoint and host != PGHOST, "Set both widgets to a BRANCH, not production"


def branch(query):
    with pg_connect(host, endpoint) as conn, conn.cursor() as cur:
        cur.execute(query)
        if cur.description:
            return pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description])

# COMMAND ----------

before = branch("SELECT * FROM risk.replay_rules(24)")
display(before)

# COMMAND ----------

# stricter draft rule, on the branch only
branch("UPDATE risk.rules SET value = 2 WHERE rule_key = 'attempts_5m_step_up'")
display(branch("SELECT * FROM risk.replay_rules(24)"))      # compare honest_customers with the run above
