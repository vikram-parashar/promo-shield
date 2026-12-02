# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 04 · Model → reasons → serve back to Lakebase

# COMMAND ----------

# MAGIC %pip install -q mlflow scikit-learn "psycopg[binary]>=3.2" "databricks-sdk>=0.81.0"
# MAGIC %restart_python

# COMMAND ----------

import mlflow, pandas as pd
from mlflow.models import infer_signature
import model as m
from features import MODEL_FEATURES
from config import *

mlflow.set_registry_uri("databricks-uc")
me = spark.sql("SELECT current_user()").first()[0]
mlflow.set_experiment(f"/Users/{me}/{EXPERIMENT_NAME}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Train on what we observed; grade on the hidden truth
# MAGIC Unreviewed recent checkouts are left out: their labels have not arrived yet.

# COMMAND ----------

data = spark.sql(f"""
  SELECT f.*, l.label, l.label_source, CASE WHEN t.checkout_id IS NULL THEN 0 ELSE 1 END AS truth
  FROM {GOLD}.checkout_features f
  JOIN {GOLD}.checkout_labels l USING (checkout_id)
  LEFT JOIN {SILVER}.ground_truth t USING (checkout_id)""").toPandas()
data["created_at"] = pd.to_datetime(data.created_at, utc=True)
data[MODEL_FEATURES] = data[MODEL_FEATURES].astype(float).fillna(0)
mature = data[(data.created_at < data.created_at.max() - pd.Timedelta(days=LABEL_MATURITY_DAYS))
              | (data.label_source == "analyst")]

with mlflow.start_run(run_name="logistic_regression"):
    fitted, threshold, metrics = m.train(mature)
    mlflow.log_params({"threshold": round(threshold, 3), "rows": len(mature), "features": len(MODEL_FEATURES)})
    mlflow.log_metrics(metrics)
    info = mlflow.sklearn.log_model(fitted, name="model", registered_model_name=MODEL_NAME,
                                    signature=infer_signature(mature[MODEL_FEATURES], fitted.predict(mature[MODEL_FEATURES].head(100))),
                                    serialization_format="cloudpickle")
mlflow.MlflowClient().set_registered_model_alias(MODEL_NAME, MODEL_ALIAS, info.registered_model_version)
print(metrics)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Score with the champion, explain, aggregate

# COMMAND ----------

champion = mlflow.sklearn.load_model(f"models:/{MODEL_NAME}@{MODEL_ALIAS}")
recent = data[data.created_at >= data.created_at.max() - pd.Timedelta(days=7)].copy()
recent["score"] = champion.predict_proba(recent[MODEL_FEATURES])[:, 1]
flagged = recent[recent.score >= threshold].copy()
flagged["reason"] = m.reasons(champion, flagged)
flagged["risk_score"] = (flagged.score * 100).round().astype(int)
flagged = flagged.sort_values("created_at", ascending=False)[
    ["checkout_id", "user_id", "created_at", "score", "risk_score", "reason"]].head(2000)
accounts = m.account_risk(flagged, threshold)

zones = spark.sql(f"""
  WITH last AS (SELECT *, row_number() OVER (PARTITION BY zone_id ORDER BY snapshot_ts DESC) AS rn
                FROM {SILVER}.zone_supply_snapshots)
  SELECT zone_id, pending_orders / greatest(active_riders, 1) AS rider_tension, snapshot_ts AS as_of
  FROM last WHERE rn = 1""").toPandas()
zones["suggested_surge"] = pd.cut(zones.rider_tension.astype(float), [-1, 1.0, 1.5, 2.5, float("inf")],
                                  labels=[1.0, 1.15, 1.3, 1.5]).astype(float)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Optional: let an LLM rewrite the reasons (`USE_LLM_REASONS` in config)

# COMMAND ----------

if USE_LLM_REASONS and len(flagged):
    spark.createDataFrame(flagged.head(100)).createOrReplaceTempView("to_explain")
    better = spark.sql(f"""SELECT checkout_id, ai_query('{LLM_ENDPOINT}', concat(
        'In one plain sentence for a fraud analyst, explain why this food delivery checkout looks like promo abuse. ',
        'Use only these facts: ', reason)) AS text FROM to_explain""").toPandas().set_index("checkout_id").text
    flagged["reason"] = flagged.checkout_id.map(better).fillna(flagged.reason)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Publish: Delta for history, Lakebase for the guard and the app
# MAGIC Rows are replaced inside one transaction: readers never see an empty table and grants survive.

# COMMAND ----------

def publish(df, gold_table, pg_table, columns):
    df = df[columns]
    if len(df):
        spark.createDataFrame(df).write.mode("overwrite").option("overwriteSchema", "true") \
             .saveAsTable(f"{GOLD}.{gold_table}")
    elif spark.catalog.tableExists(f"{GOLD}.{gold_table}"):
        spark.sql(f"DELETE FROM {GOLD}.{gold_table}")
    with pg_connect(autocommit=False) as conn, conn.cursor() as cur:
        cur.execute(f"DELETE FROM {pg_table}")
        with cur.copy(f"COPY {pg_table} ({', '.join(columns)}) FROM STDIN") as cp:
            for row in df.astype(object).itertuples(index=False, name=None):
                cp.write_row(row)
        conn.commit()
    print(pg_table, len(df))


publish(accounts, "account_risk", "serving.promo_account_risk",
        ["user_id", "risk_score", "risk_level", "reason", "scored_at"])
publish(flagged, "flagged_checkouts", "serving.flagged_checkouts",
        ["checkout_id", "user_id", "created_at", "risk_score", "reason"])
publish(zones, "zone_surge_state", "serving.zone_surge_state",
        ["zone_id", "rider_tension", "suggested_surge", "as_of"])
