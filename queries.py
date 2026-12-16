"""The app's SQL, kept apart from the UI so tests can run it."""
OVERVIEW = """
SELECT count(*) AS checkouts,
  count(*) FILTER (WHERE decision = 'DECLINE') AS declined,
  count(*) FILTER (WHERE decision = 'STEP_UP') AS step_up,
  coalesce(sum(c.promo_discount + c.fee_waived - d.approved_discount - d.approved_fee_waived), 0) AS withheld,
  coalesce(percentile_cont(0.95) WITHIN GROUP (ORDER BY d.latency_ms), 0) AS p95
FROM risk.checkout_decisions d JOIN checkouts c USING (checkout_id)
WHERE d.decided_at > now() - interval '1 hour'"""

QUEUE = """
WITH open AS (
  SELECT checkout_id, decision AS source, reasons FROM risk.checkout_decisions
  WHERE decision IN ('STEP_UP', 'DECLINE') AND decided_at > now() - interval '24 hours'
  UNION ALL
  SELECT checkout_id, 'MODEL', reason FROM serving.flagged_checkouts),
one AS (SELECT DISTINCT ON (checkout_id) * FROM open ORDER BY checkout_id, source = 'MODEL')
SELECT o.checkout_id, o.source, o.reasons, c.user_id, u.full_name, c.cart_value, c.promo_code, c.created_at
FROM one o JOIN checkouts c USING (checkout_id) JOIN users u ON u.user_id = c.user_id
WHERE NOT EXISTS (SELECT 1 FROM risk.case_reviews r WHERE r.checkout_id = o.checkout_id)
ORDER BY c.created_at DESC LIMIT 20"""

REVIEW = """INSERT INTO risk.case_reviews (checkout_id, verdict) VALUES (%s, %s) ON CONFLICT (checkout_id) DO NOTHING"""

ACCOUNTS = """
SELECT a.user_id, u.full_name, a.risk_score, a.risk_level, a.reason
FROM serving.promo_account_risk a JOIN users u USING (user_id)
WHERE NOT EXISTS (SELECT 1 FROM risk.entity_blocklist b WHERE b.entity_type = 'user' AND b.entity_id = a.user_id)
  AND NOT EXISTS (SELECT 1 FROM risk.account_reviews r WHERE r.user_id = a.user_id)
ORDER BY a.risk_score DESC LIMIT 25"""

BLOCK = """INSERT INTO risk.entity_blocklist (entity_type, entity_id, reason) VALUES ('user', %s, %s) ON CONFLICT DO NOTHING"""
DISMISS = """INSERT INTO risk.account_reviews (user_id, verdict) VALUES (%s, 'cleared') ON CONFLICT DO NOTHING"""
BLOCKED = """SELECT entity_type, entity_id, reason, added_at FROM risk.entity_blocklist ORDER BY added_at DESC"""
UNBLOCK = """DELETE FROM risk.entity_blocklist WHERE entity_type = %s AND entity_id = %s"""
RULES = """SELECT rule_key, value, description FROM risk.rules ORDER BY rule_key"""
SAVE_RULE = """UPDATE risk.rules SET value = %s WHERE rule_key = %s"""
ZONES = """SELECT zone_id, rider_tension, suggested_surge, as_of FROM serving.zone_surge_state ORDER BY zone_id"""
