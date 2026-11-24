"""One definition of every feature.

The same SQL runs in two places:
  * Postgres, for one checkout, inside the live guard   (online_function_sql)
  * Spark, for every checkout, in the gold layer         (offline_sql)
Only the few expressions in DIALECTS differ between the engines.
Every feature uses only what was known when the checkout happened.
"""
LOCAL_TZ = "Asia/Kolkata"

DIALECTS = {
    "postgres": {
        "local_ts": f"(c.created_at AT TIME ZONE '{LOCAL_TZ}')",
        "dow": f"extract(DOW FROM (c.created_at AT TIME ZONE '{LOCAL_TZ}'))",
        "age_mins": "floor(extract(epoch FROM c.created_at) - extract(epoch FROM u.signup_ts)) / 60.0",
    },
    "spark": {
        "local_ts": f"from_utc_timestamp(c.created_at, '{LOCAL_TZ}')",
        "dow": f"dayofweek(from_utc_timestamp(c.created_at, '{LOCAL_TZ}')) - 1",
        "age_mins": "floor(unix_micros(c.created_at) / 1e6 - unix_micros(u.signup_ts) / 1e6) / 60.0",
    },
}

TABLES = ["users", "restaurants", "promos", "checkouts", "order_events", "zone_supply_snapshots"]

SQL = """
WITH c AS (SELECT * FROM {checkouts} WHERE {scope}),

by_user AS (
  SELECT c.checkout_id,
    count(CASE WHEN h.created_at >= c.created_at - INTERVAL '5' MINUTE THEN 1 END) AS attempts_5m,
    count(CASE WHEN h.created_at >= c.created_at - INTERVAL '1' HOUR THEN 1 END)   AS attempts_1h,
    count(CASE WHEN h.created_at >= c.created_at - INTERVAL '24' HOUR THEN 1 END)  AS attempts_24h,
    count(CASE WHEN h.created_at >= c.created_at - INTERVAL '30' DAY AND h.promo_code IS NOT NULL THEN 1 END) * 1.0
      / nullif(count(CASE WHEN h.created_at >= c.created_at - INTERVAL '30' DAY THEN 1 END), 0) AS promo_ratio_30d,
    count(CASE WHEN h.created_at >= c.created_at - INTERVAL '30' DAY AND p.promo_type = 'REFERRAL' THEN 1 END)
      AS referral_redemptions_30d
  FROM c
  JOIN {checkouts} h ON h.user_id = c.user_id
   AND h.created_at <= c.created_at AND h.created_at >= c.created_at - INTERVAL '90' DAY
  LEFT JOIN {promos} p ON p.promo_code = h.promo_code
  GROUP BY c.checkout_id),

-- outcomes of EARLIER checkouts, only as far as they were known at this moment
outcomes AS (
  SELECT c.checkout_id, h.checkout_id AS past_id, h.surge_multiplier, h.promo_code,
    max(CASE WHEN e.event_type = 'ABANDONED' THEN 1 ELSE 0 END) AS abandoned,
    max(CASE WHEN e.event_type = 'CANCELLED' THEN 1 ELSE 0 END) AS cancelled,
    max(CASE WHEN e.event_type IN ('REFUNDED', 'CLAWED_BACK') THEN 1 ELSE 0 END) AS refunded,
    max(CASE WHEN e.event_type = 'PROMO_REJECTED' THEN 1 ELSE 0 END) AS rejected
  FROM c
  JOIN {checkouts} h ON h.user_id = c.user_id
   AND h.created_at < c.created_at AND h.created_at >= c.created_at - INTERVAL '90' DAY
  LEFT JOIN {order_events} e ON e.checkout_id = h.checkout_id AND e.event_ts < c.created_at
  GROUP BY c.checkout_id, h.checkout_id, h.surge_multiplier, h.promo_code),

by_outcome AS (
  SELECT checkout_id,
    avg(abandoned * 1.0) AS abandon_rate_90d,
    avg(cancelled * 1.0) AS cancel_rate_90d,
    avg(refunded * 1.0)  AS refund_rate_90d,
    sum(CASE WHEN promo_code IS NOT NULL THEN rejected ELSE 0 END) * 1.0
      / nullif(count(promo_code), 0) AS promo_reject_ratio,
    coalesce(avg(CASE WHEN surge_multiplier > 1 THEN greatest(cancelled, abandoned) * 1.0 END), 0)
      - coalesce(avg(CASE WHEN surge_multiplier <= 1 THEN greatest(cancelled, abandoned) * 1.0 END), 0)
      AS surge_dropoff_delta
  FROM outcomes GROUP BY checkout_id),

by_device AS (
  SELECT c.checkout_id,
    count(DISTINCT CASE WHEN h.created_at >= c.created_at - INTERVAL '7' DAY THEN h.user_id END) AS device_accounts_7d,
    count(DISTINCT h.user_id) AS device_accounts_30d,
    max(CASE WHEN h.checkout_id <> c.checkout_id AND p.promo_type IN ('FIRST_ORDER', 'REFERRAL') THEN 1 ELSE 0 END)
      AS device_used_signup_promo
  FROM c
  JOIN {checkouts} h ON h.device_id = c.device_id
   AND h.created_at <= c.created_at AND h.created_at >= c.created_at - INTERVAL '30' DAY
  LEFT JOIN {promos} p ON p.promo_code = h.promo_code
  GROUP BY c.checkout_id),

by_subnet AS (
  SELECT c.checkout_id, count(DISTINCT h.user_id) AS subnet_accounts_24h
  FROM c
  JOIN {checkouts} h ON h.ip_subnet = c.ip_subnet
   AND h.created_at <= c.created_at AND h.created_at >= c.created_at - INTERVAL '24' HOUR
  GROUP BY c.checkout_id),

by_address AS (
  SELECT c.checkout_id, count(DISTINCT h.user_id) AS address_accounts_30d
  FROM c
  JOIN {checkouts} h ON h.delivery_address_hash = c.delivery_address_hash
   AND h.created_at <= c.created_at AND h.created_at >= c.created_at - INTERVAL '30' DAY
  GROUP BY c.checkout_id),

supply AS (
  SELECT c.checkout_id, s.pending_orders * 1.0 / greatest(s.active_riders, 1) AS tension, s.rain_mm,
    CASE WHEN s.snapshot_ts <= c.created_at - INTERVAL '15' MINUTE THEN 1 ELSE 0 END AS is_old,
    row_number() OVER (
      PARTITION BY c.checkout_id, CASE WHEN s.snapshot_ts <= c.created_at - INTERVAL '15' MINUTE THEN 1 ELSE 0 END
      ORDER BY s.snapshot_ts DESC, s.snapshot_id DESC) AS rn
  FROM c
  JOIN {zone_supply_snapshots} s ON s.zone_id = c.zone_id AND s.active_riders >= 0
   AND s.snapshot_ts <= c.created_at AND s.snapshot_ts >= c.created_at - INTERVAL '30' MINUTE),

by_supply AS (
  SELECT checkout_id,
    max(CASE WHEN is_old = 0 THEN tension END) AS tension_now,
    max(CASE WHEN is_old = 1 THEN tension END) AS tension_before,
    max(rain_mm) AS rain_mm
  FROM supply WHERE rn = 1 GROUP BY checkout_id)

SELECT c.checkout_id, c.user_id, c.device_id, c.zone_id, c.created_at, p.promo_type,
  c.cart_value * 1.0 AS cart_value,
  {age_mins} AS account_age_mins,
  d.device_accounts_7d, d.device_accounts_30d, d.device_used_signup_promo,
  n.subnet_accounts_24h, a.address_accounts_30d,
  CASE WHEN c.delivery_address_hash <> c.billing_address_hash THEN 1 ELSE 0 END AS address_mismatch,
  b.attempts_5m, b.attempts_1h, b.attempts_24h, b.promo_ratio_30d, b.referral_redemptions_30d,
  coalesce(o.promo_reject_ratio, 0) AS promo_reject_ratio,
  coalesce(o.abandon_rate_90d, 0) AS abandon_rate_90d,
  coalesce(o.cancel_rate_90d, 0) AS cancel_rate_90d,
  coalesce(o.refund_rate_90d, 0) AS refund_rate_90d,
  coalesce(o.surge_dropoff_delta, 0) AS surge_dropoff_delta,
  (c.cart_value - coalesce(p.min_cart, 0)) * 1.0 AS gap_promo_threshold,
  (c.cart_value - r.free_delivery_threshold) * 1.0 AS gap_free_delivery,
  (c.promo_discount + c.fee_waived) * 1.0 / greatest(c.cart_value * r.margin_rate, 1) AS margin_leakage_ratio,
  CASE WHEN c.payment_is_new THEN 1 ELSE 0 END AS payment_is_new,
  CASE WHEN c.payment_method = 'COD' THEN 1 ELSE 0 END AS payment_is_cod,
  c.wallet_balance * 1.0 AS wallet_balance, c.free_delivery_credits,
  coalesce(s.tension_now, 0) AS rider_tension,
  coalesce(s.tension_now - s.tension_before, 0) AS rider_tension_delta,
  coalesce(s.rain_mm, 0) AS rain_mm,
  c.surge_multiplier * 1.0 AS surge_multiplier,
  extract(HOUR FROM {local_ts}) AS local_hour,
  CASE WHEN extract(HOUR FROM {local_ts}) IN (12, 13, 19, 20, 21) THEN 1 ELSE 0 END AS is_peak,
  CASE WHEN extract(HOUR FROM {local_ts}) IN (23, 0, 1, 2) THEN 1 ELSE 0 END AS is_late_night,
  {dow} AS day_of_week
FROM c
JOIN {users} u ON u.user_id = c.user_id
JOIN {restaurants} r ON r.restaurant_id = c.restaurant_id
LEFT JOIN {promos} p ON p.promo_code = c.promo_code
JOIN by_user b ON b.checkout_id = c.checkout_id
JOIN by_device d ON d.checkout_id = c.checkout_id
JOIN by_subnet n ON n.checkout_id = c.checkout_id
JOIN by_address a ON a.checkout_id = c.checkout_id
LEFT JOIN by_outcome o ON o.checkout_id = c.checkout_id
LEFT JOIN by_supply s ON s.checkout_id = c.checkout_id
"""

# model inputs (every one is a column of the SQL above)
MODEL_FEATURES = [
    "account_age_mins", "device_accounts_7d", "device_accounts_30d", "device_used_signup_promo",
    "subnet_accounts_24h", "address_accounts_30d", "address_mismatch", "attempts_5m", "attempts_1h",
    "attempts_24h", "promo_ratio_30d", "referral_redemptions_30d", "promo_reject_ratio", "abandon_rate_90d",
    "cancel_rate_90d", "refund_rate_90d", "gap_promo_threshold", "gap_free_delivery", "margin_leakage_ratio",
    "payment_is_new", "payment_is_cod", "wallet_balance", "free_delivery_credits",
]


def render(dialect, scope="1 = 1", prefix=""):
    """prefix is the schema holding the tables, e.g. 'workspace.promo_shield_silver.'"""
    names = {t: prefix + t for t in TABLES}
    return SQL.format(scope=scope, **names, **DIALECTS[dialect])


def offline_sql(silver_schema):
    return render("spark", prefix=silver_schema + ".")


def online_function_sql():
    body = render("postgres", scope="checkout_id = p_checkout_id")
    return ("CREATE OR REPLACE FUNCTION risk.checkout_features(p_checkout_id TEXT) RETURNS JSONB "
            "LANGUAGE sql STABLE AS $f$ SELECT to_jsonb(x) FROM (" + body + ") x $f$;")
