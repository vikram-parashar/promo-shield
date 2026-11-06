-- Everything that lives in Lakebase Postgres. Safe to run again.
-- After this file, run features.online_function_sql() (notebook 01 does both).
CREATE SCHEMA IF NOT EXISTS risk;
CREATE SCHEMA IF NOT EXISTS sim;
CREATE SCHEMA IF NOT EXISTS serving;

-- ============ app tables ============
-- updated_at defaults to load time, so a re-seed is still picked up by change capture.
CREATE TABLE IF NOT EXISTS users (
  user_id TEXT PRIMARY KEY, full_name TEXT NOT NULL, phone TEXT NOT NULL,
  referral_code TEXT NOT NULL, referred_by TEXT, home_zone_id TEXT NOT NULL,
  signup_ts TIMESTAMPTZ NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS restaurants (
  restaurant_id TEXT PRIMARY KEY, name TEXT NOT NULL, zone_id TEXT NOT NULL, category TEXT NOT NULL,
  margin_rate NUMERIC(4,3) NOT NULL, free_delivery_threshold NUMERIC(8,2) NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS promos (
  promo_code TEXT PRIMARY KEY, promo_type TEXT NOT NULL, min_cart NUMERIC(8,2) NOT NULL,
  discount NUMERIC(8,2) NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT now());
-- one row per checkout ATTEMPT; never updated. What happened next is in order_events.
CREATE TABLE IF NOT EXISTS checkouts (
  checkout_id TEXT PRIMARY KEY, idempotency_key TEXT NOT NULL UNIQUE,
  user_id TEXT NOT NULL REFERENCES users, device_id TEXT NOT NULL,
  ip_address TEXT NOT NULL, ip_subnet TEXT NOT NULL,
  delivery_address_hash TEXT NOT NULL, billing_address_hash TEXT NOT NULL,
  zone_id TEXT NOT NULL, restaurant_id TEXT NOT NULL REFERENCES restaurants,
  item_count INT NOT NULL, cart_value NUMERIC(10,2) NOT NULL,
  delivery_fee NUMERIC(8,2) NOT NULL, promo_code TEXT REFERENCES promos,
  promo_discount NUMERIC(8,2) NOT NULL, fee_waived NUMERIC(8,2) NOT NULL,
  surge_multiplier NUMERIC(4,2) NOT NULL, payment_method TEXT NOT NULL, payment_is_new BOOLEAN NOT NULL,
  wallet_balance NUMERIC(10,2) NOT NULL, free_delivery_credits INT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS order_events (
  event_id TEXT PRIMARY KEY, checkout_id TEXT NOT NULL REFERENCES checkouts,
  event_type TEXT NOT NULL CHECK (event_type IN
    ('PLACED','ABANDONED','CANCELLED','DELIVERED','REFUNDED','CLAWED_BACK','PROMO_REJECTED')),
  event_ts TIMESTAMPTZ NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS zone_supply_snapshots (
  snapshot_id TEXT PRIMARY KEY, zone_id TEXT NOT NULL, snapshot_ts TIMESTAMPTZ NOT NULL,
  pending_orders INT NOT NULL, active_riders INT NOT NULL, rain_mm NUMERIC(5,1) NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now());

CREATE INDEX IF NOT EXISTS ix_co_user    ON checkouts(user_id, created_at);
CREATE INDEX IF NOT EXISTS ix_co_device  ON checkouts(device_id, created_at);
CREATE INDEX IF NOT EXISTS ix_co_subnet  ON checkouts(ip_subnet, created_at);
CREATE INDEX IF NOT EXISTS ix_co_address ON checkouts(delivery_address_hash, created_at);
CREATE INDEX IF NOT EXISTS ix_ev_co      ON order_events(checkout_id, event_ts);
CREATE INDEX IF NOT EXISTS ix_supply     ON zone_supply_snapshots(zone_id, snapshot_ts);

-- simulator answer key: used only to grade, never by the guard or features
CREATE TABLE IF NOT EXISTS sim.ground_truth (
  checkout_id TEXT PRIMARY KEY, scenario TEXT NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT now());

-- ============ guard ============
CREATE TABLE IF NOT EXISTS risk.rules (
  rule_key TEXT PRIMARY KEY, value NUMERIC NOT NULL, description TEXT NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now());
INSERT INTO risk.rules (rule_key, value, description) VALUES
  ('device_accounts_decline', 4,   'Signup promo declined when this many accounts share a device (30d)'),
  ('device_accounts_step_up', 2,   'Signup promo needs verification: device already used one'),
  ('address_accounts_step_up', 8,  'Signup promo needs verification at a crowded address (30d)'),
  ('attempts_5m_step_up', 5,       'Verify after this many checkout attempts in 5 minutes'),
  ('cancel_rate_drop_delivery', 0.35, 'No free delivery above this cancel rate near the threshold'),
  ('threshold_hug_rupees', 30,     'Cart this close above a threshold counts as hugging it'),
  ('leakage_cap_ratio', 1.5,       'Cap the promo when subsidy exceeds margin by this factor')
ON CONFLICT (rule_key) DO NOTHING;

CREATE TABLE IF NOT EXISTS risk.entity_blocklist (
  entity_type TEXT NOT NULL CHECK (entity_type IN ('user','device')), entity_id TEXT NOT NULL,
  reason TEXT NOT NULL, added_at TIMESTAMPTZ NOT NULL DEFAULT now(), PRIMARY KEY (entity_type, entity_id));
CREATE TABLE IF NOT EXISTS risk.checkout_decisions (
  checkout_id TEXT PRIMARY KEY REFERENCES checkouts, decided_at TIMESTAMPTZ NOT NULL,
  decision TEXT NOT NULL, reasons TEXT NOT NULL,
  approved_discount NUMERIC(8,2) NOT NULL, approved_fee_waived NUMERIC(8,2) NOT NULL,
  latency_ms NUMERIC(10,3) NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE INDEX IF NOT EXISTS ix_dec_time ON risk.checkout_decisions(decided_at);
CREATE TABLE IF NOT EXISTS risk.case_reviews (
  checkout_id TEXT PRIMARY KEY REFERENCES checkouts,
  verdict TEXT NOT NULL CHECK (verdict IN ('genuine','abuse')),
  reviewed_at TIMESTAMPTZ NOT NULL DEFAULT now(), updated_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS risk.account_reviews (
  user_id TEXT PRIMARY KEY, verdict TEXT NOT NULL CHECK (verdict = 'cleared'),
  reviewed_at TIMESTAMPTZ NOT NULL DEFAULT now());

-- ============ served back from the lakehouse (rows replaced in place, grants survive) ============
CREATE TABLE IF NOT EXISTS serving.promo_account_risk (
  user_id TEXT PRIMARY KEY, risk_score INT NOT NULL, risk_level TEXT NOT NULL, reason TEXT NOT NULL,
  scored_at TIMESTAMPTZ NOT NULL);
CREATE TABLE IF NOT EXISTS serving.flagged_checkouts (
  checkout_id TEXT PRIMARY KEY, user_id TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL,
  risk_score INT NOT NULL, reason TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS serving.zone_surge_state (
  zone_id TEXT PRIMARY KEY, rider_tension DOUBLE PRECISION NOT NULL, suggested_surge NUMERIC(4,2) NOT NULL,
  as_of TIMESTAMPTZ NOT NULL);

-- updated_at trigger and index for tables that change capture reads
CREATE OR REPLACE FUNCTION set_updated_at() RETURNS trigger LANGUAGE plpgsql AS
$$ BEGIN NEW.updated_at := now(); RETURN NEW; END $$;
DO $$
DECLARE t TEXT;
BEGIN
  FOREACH t IN ARRAY ARRAY['users','restaurants','promos','checkouts','order_events','zone_supply_snapshots',
                           'risk.checkout_decisions','risk.case_reviews','sim.ground_truth'] LOOP
    EXECUTE format('DROP TRIGGER IF EXISTS trg_updated ON %s', t);
    EXECUTE format('CREATE TRIGGER trg_updated BEFORE UPDATE ON %s FOR EACH ROW EXECUTE FUNCTION set_updated_at()', t);
    EXECUTE format('CREATE INDEX IF NOT EXISTS %I ON %s(updated_at)', 'ix_upd_' || replace(t, '.', '_'), t);
  END LOOP;
END $$;

-- ============ decision logic: reads only ============
CREATE OR REPLACE FUNCTION risk.evaluate_checkout(p_checkout_id TEXT)
RETURNS TABLE (decision TEXT, reasons TEXT)
LANGUAGE plpgsql STABLE AS $$
DECLARE
  r JSONB; f JSONB; co checkouts%ROWTYPE;
  v_level TEXT; v_score INT;
  v_rank INT := 0;                 -- 0 allow, 1 cap promo, 2 drop free delivery, 3 step up, 4 decline
  v_reasons TEXT[] := ARRAY[]::TEXT[];
  v_signup BOOLEAN; v_subsidy BOOLEAN;
BEGIN
  SELECT * INTO co FROM checkouts WHERE checkout_id = p_checkout_id;
  IF EXISTS (SELECT 1 FROM risk.entity_blocklist b
             WHERE (b.entity_type = 'user' AND b.entity_id = co.user_id)
                OR (b.entity_type = 'device' AND b.entity_id = co.device_id)) THEN
    RETURN QUERY SELECT 'DECLINE'::TEXT, 'Account or device is on the blocklist'::TEXT; RETURN;
  END IF;

  v_subsidy := co.promo_discount > 0 OR co.fee_waived > 0;
  IF NOT v_subsidy THEN                       -- nothing to protect
    RETURN QUERY SELECT 'ALLOW'::TEXT, ''::TEXT; RETURN;
