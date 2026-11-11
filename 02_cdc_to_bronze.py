# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02 · Change capture: Lakebase → bronze
# MAGIC Each pass re-reads a short **overlap window** before the last watermark, then MERGEs on
# MAGIC `(primary key, updated_at)`. Late commits are caught and re-reads add nothing, so reruns are safe.
# MAGIC If your workspace offers Lakebase Change Data Feed, it can replace this notebook.

# COMMAND ----------

# MAGIC %pip install -q "psycopg[binary]>=3.2" "databricks-sdk>=0.81.0"
# MAGIC %restart_python

# COMMAND ----------

from pyspark.sql import functions as F, types as T
from config import *

dbutils.widgets.dropdown("full_reset", "no", ["no", "yes"])
if dbutils.widgets.get("full_reset") == "yes":
    spark.sql(f"DROP SCHEMA IF EXISTS {BRONZE} CASCADE")
for schema in (BRONZE, SILVER, GOLD):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")

# Postgres type id -> Spark type, so both read paths give identical bronze schemas
PG_TYPES = {16: T.BooleanType(), 20: T.LongType(), 23: T.IntegerType(), 25: T.StringType(),
            701: T.DoubleType(), 1700: T.DoubleType(), 1184: T.TimestampType()}

# COMMAND ----------

def read_changes(table, since):
    if CDC_SOURCE == "uc_catalog":
        df = spark.table(f"{LAKEBASE_CATALOG}.{table}")
        if since:
            df = df.where(F.col("updated_at") > F.lit(since))
        return df.select([F.col(f.name).cast("double") if f.dataType.typeName() == "decimal" else F.col(f.name)
                          for f in df.schema.fields])
    frames = []
    with pg_connect(autocommit=False) as conn, conn.cursor(name="cdc") as cur:   # server-side cursor
        cur.execute(f"SELECT * FROM {table} WHERE updated_at > %s", (since or "1970-01-01",))
        rows = cur.fetchmany(50_000)
        schema = T.StructType([T.StructField(c.name, PG_TYPES[c.type_code]) for c in cur.description])
        if not rows and not since:          # first run of an empty table: still create it for the pipeline
            return spark.createDataFrame([], schema)
        while rows:
            batch = [[float(v) if type(v).__name__ == "Decimal" else v for v in r] for r in rows]
            frames.append(spark.createDataFrame(batch, schema))
            rows = cur.fetchmany(50_000)
    if not frames:
        return None
    out = frames[0]
    for f in frames[1:]:
        out = out.unionByName(f)
    return out


def copy_table(table, key):
    target = f"{BRONZE}.{table.split('.')[1]}_changes"
    since = None
    if spark.catalog.tableExists(target):
        since = spark.sql(f"SELECT max(updated_at) - INTERVAL {CDC_OVERLAP_MINUTES} MINUTES FROM {target}").first()[0]
    df = read_changes(table, since)
    if df is None:
        return 0
    df = df.withColumn("_ingested_at", F.current_timestamp())
    if not spark.catalog.tableExists(target):
        df.write.saveAsTable(target)
        return spark.table(target).count()
    df.createOrReplaceTempView("incoming")
    res = spark.sql(f"""MERGE INTO {target} t USING incoming s
                        ON t.{key} = s.{key} AND t.updated_at = s.updated_at
                        WHEN NOT MATCHED THEN INSERT *""").first()
    return res["num_inserted_rows"]

# COMMAND ----------

for table, key in CDC_TABLES.items():
    print(f"{table}: {copy_table(table, key):,} new rows")
