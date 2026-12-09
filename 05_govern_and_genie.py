# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 05 · Govern and ask
# MAGIC Masking, business views and Genie setup. The refresh job is defined in `databricks.yml`.

# COMMAND ----------

from config import *

spark.sql(f"""CREATE OR REPLACE FUNCTION {GOLD}.mask_phone(p STRING) RETURNS STRING
  RETURN CASE WHEN is_account_group_member('pii_readers') THEN p ELSE concat('+91******', right(p, 4)) END""")
spark.sql(f"""CREATE OR REPLACE VIEW {GOLD}.risky_accounts
  COMMENT 'Accounts the model flagged in the last 7 days'
  AS SELECT a.user_id, u.full_name, {GOLD}.mask_phone(u.phone) AS phone, a.risk_score, a.risk_level, a.reason
     FROM {GOLD}.account_risk a JOIN {SILVER}.users u USING (user_id)""")
spark.sql(f"""CREATE OR REPLACE VIEW {GOLD}.margin_leakage_summary
  COMMENT 'Daily subsidy (discount + waived fee) against estimated gross margin, by zone, in INR'
  AS SELECT to_date(from_utc_timestamp(c.created_at, 'Asia/Kolkata')) AS day, c.zone_id,
            sum(c.cart_value * r.margin_rate) AS est_margin_inr,
            sum(c.promo_discount + c.fee_waived) AS subsidy_inr,
            sum(c.promo_discount + c.fee_waived) / nullif(sum(c.cart_value * r.margin_rate), 0) AS leakage_ratio
     FROM {SILVER}.checkouts c JOIN {SILVER}.restaurants r USING (restaurant_id)
     GROUP BY 1, 2""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Genie
# MAGIC New > Genie space. Add `daily_summary`, `risky_accounts`, `margin_leakage_summary`. Paste these instructions.

# COMMAND ----------

print("""You answer questions about promo abuse for a simulated food delivery business in Gurgaon.
- Money is in INR. Days are in India time.
- "Subsidy" = promo discount plus waived delivery fee.
- "Money saved" = daily_summary.subsidy_withheld_inr. It includes false positives, so say it is an upper bound.
Sample questions: Which zone leaks the most margin? How much subsidy did we withhold this week?
Which accounts are high risk and why?""")
