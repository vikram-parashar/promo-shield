"""03 · Lakeflow Spark Declarative Pipeline: bronze changes -> silver -> gold.

Silver keeps one row per key (AUTO CDC handles duplicates and late arrivals), quarantines bad rows and keeps
user history. Gold runs the feature SQL from features.py, the same definition the live guard uses.
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

import features
from config import BRONZE, GOLD, SILVER

RULES = {   # table -> data quality rules
    "checkouts": {"positive_cart": "cart_value > 0", "has_items": "item_count > 0",
                  "discount_within_cart": "promo_discount <= cart_value"},
    "zone_supply_snapshots": {"riders_not_negative": "active_riders >= 0", "orders_not_negative": "pending_orders >= 0"},
}
KEYS = {
    "users": "user_id", "restaurants": "restaurant_id", "promos": "promo_code", "checkouts": "checkout_id",
    "order_events": "event_id", "zone_supply_snapshots": "snapshot_id", "checkout_decisions": "checkout_id",
    "case_reviews": "checkout_id", "ground_truth": "checkout_id",
}


def silver(table, key):
    source = f"{table}_src"
    rules = RULES.get(table, {})

    def _src():
        return spark.readStream.table(f"{BRONZE}.{table}_changes")

    dp.temporary_view(name=source)(dp.expect_all_or_drop(rules)(_src) if rules else _src)

    history = table == "users"
    target = f"{SILVER}.users_history" if history else f"{SILVER}.{table}"
    dp.create_streaming_table(name=target)
    dp.create_auto_cdc_flow(target=target, source=source, keys=[key], sequence_by=F.col("updated_at"),
                            except_column_list=["_ingested_at"], stored_as_scd_type=2 if history else 1)

    if rules:
        broken = " OR ".join(f"NOT coalesce({r}, false)" for r in rules.values())

        @dp.table(name=f"{SILVER}.{table}_quarantine")
        def _quarantine():
            return spark.readStream.table(f"{BRONZE}.{table}_changes").where(broken)


for name, key in KEYS.items():
    silver(name, key)


@dp.materialized_view(name=f"{SILVER}.users")
def users():
    return spark.read.table(f"{SILVER}.users_history").where("__END_AT IS NULL").drop("__START_AT", "__END_AT")


@dp.materialized_view(name=f"{GOLD}.checkout_features", comment="Point-in-time features, one row per checkout")
def checkout_features():
    return spark.sql(features.offline_sql(SILVER))


@dp.materialized_view(name=f"{GOLD}.checkout_labels", comment="Analyst verdict first, then clawbacks")
def checkout_labels():
    return spark.sql(f"""
      WITH claw AS (SELECT checkout_id, min(event_ts) AS at FROM {SILVER}.order_events
                    WHERE event_type = 'CLAWED_BACK' GROUP BY checkout_id)
      SELECT c.checkout_id,
        CASE WHEN r.verdict = 'abuse' THEN 1 WHEN r.verdict = 'genuine' THEN 0
             WHEN k.checkout_id IS NOT NULL THEN 1 ELSE 0 END AS label,
        CASE WHEN r.verdict IS NOT NULL THEN 'analyst' WHEN k.checkout_id IS NOT NULL THEN 'clawback'
             ELSE 'none' END AS label_source,
        coalesce(r.reviewed_at, k.at) AS label_available_at
      FROM {SILVER}.checkouts c
      LEFT JOIN {SILVER}.case_reviews r ON r.checkout_id = c.checkout_id
      LEFT JOIN claw k ON k.checkout_id = c.checkout_id""")


@dp.materialized_view(name=f"{GOLD}.daily_summary")
def daily_summary():
    return spark.sql(f"""
      SELECT to_date(from_utc_timestamp(c.created_at, 'Asia/Kolkata')) AS day, c.zone_id,
        count(*) AS checkouts,
        sum(c.cart_value) AS cart_value_inr,
        sum(c.promo_discount + c.fee_waived) AS subsidy_requested_inr,
        sum(c.promo_discount + c.fee_waived - d.approved_discount - d.approved_fee_waived) AS subsidy_withheld_inr,
        count_if(d.decision = 'STEP_UP') AS step_ups,
        count_if(d.decision = 'DECLINE') AS declines,
        percentile(d.latency_ms, 0.95) AS guard_p95_ms
      FROM {SILVER}.checkouts c
      LEFT JOIN {SILVER}.checkout_decisions d ON d.checkout_id = c.checkout_id
      GROUP BY 1, 2""")
