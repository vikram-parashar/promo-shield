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
  END IF;

  SELECT jsonb_object_agg(rule_key, value) INTO r FROM risk.rules;
  f := risk.checkout_features(p_checkout_id);
  v_signup := coalesce(f->>'promo_type', '') IN ('FIRST_ORDER', 'REFERRAL');

  SELECT s.risk_level, s.risk_score INTO v_level, v_score FROM serving.promo_account_risk s
   WHERE s.user_id = co.user_id
     AND NOT EXISTS (SELECT 1 FROM risk.account_reviews a WHERE a.user_id = s.user_id);
  IF v_level = 'high' THEN
    v_rank := 3; v_reasons := v_reasons || format('Model: high risk account (%s/100)', v_score);
  ELSIF v_level = 'medium' THEN
    v_rank := 1; v_reasons := v_reasons || format('Model: account on watch list (%s/100)', v_score);
  END IF;

  IF v_signup AND (f->>'device_accounts_30d')::INT >= (r->>'device_accounts_decline')::NUMERIC THEN
    v_rank := 4; v_reasons := v_reasons || format('%s accounts on this device in 30 days', f->>'device_accounts_30d');
  ELSIF v_signup AND (f->>'device_used_signup_promo')::INT = 1
        AND (f->>'device_accounts_30d')::INT >= (r->>'device_accounts_step_up')::NUMERIC THEN
    v_rank := greatest(v_rank, 3); v_reasons := v_reasons || 'Device already used a signup promo'::TEXT;
  END IF;
  IF v_signup AND (f->>'address_accounts_30d')::INT >= (r->>'address_accounts_step_up')::NUMERIC THEN
    v_rank := greatest(v_rank, 3);
    v_reasons := v_reasons || format('%s accounts ordering to this address', f->>'address_accounts_30d');
  END IF;
  IF (f->>'attempts_5m')::INT >= (r->>'attempts_5m_step_up')::NUMERIC THEN
    v_rank := greatest(v_rank, 3); v_reasons := v_reasons || format('%s attempts in 5 minutes', f->>'attempts_5m');
  END IF;
  IF co.fee_waived > 0 AND (f->>'gap_free_delivery')::NUMERIC BETWEEN 0 AND (r->>'threshold_hug_rupees')::NUMERIC
     AND (f->>'cancel_rate_90d')::NUMERIC >= (r->>'cancel_rate_drop_delivery')::NUMERIC THEN
    v_rank := greatest(v_rank, 2); v_reasons := v_reasons || 'Cart just over free delivery, frequent canceller'::TEXT;
  END IF;
  IF co.promo_discount > 0 AND (f->>'margin_leakage_ratio')::NUMERIC > (r->>'leakage_cap_ratio')::NUMERIC THEN
    v_rank := greatest(v_rank, 1); v_reasons := v_reasons || 'Subsidy far above order margin'::TEXT;
  END IF;

  RETURN QUERY SELECT (ARRAY['ALLOW','CAP_PROMO','DROP_FREE_DELIVERY','STEP_UP','DECLINE'])[v_rank + 1],
                      array_to_string(v_reasons, '; ');
END $$;

-- ============ authorize: record the checkout and decide, in ONE transaction ============
CREATE OR REPLACE FUNCTION risk.authorize_checkout(p JSONB)
RETURNS TABLE (checkout_id TEXT, decision TEXT, reasons TEXT, approved_discount NUMERIC,
               approved_fee_waived NUMERIC, latency_ms NUMERIC, duplicate BOOLEAN)
LANGUAGE plpgsql VOLATILE AS $$
#variable_conflict use_column
DECLARE t0 TIMESTAMPTZ := clock_timestamp(); co checkouts%ROWTYPE; v_id TEXT;
        v_d TEXT; v_r TEXT; v_disc NUMERIC; v_fee NUMERIC; v_ms NUMERIC;
BEGIN
  -- serialise concurrent attempts by the same user or device (always user first: no deadlock)
  PERFORM pg_advisory_xact_lock(1, hashtext(p->>'user_id'));
  PERFORM pg_advisory_xact_lock(2, hashtext(p->>'device_id'));

  SELECT c.checkout_id INTO v_id FROM checkouts c WHERE c.idempotency_key = p->>'idempotency_key';
  IF v_id IS NOT NULL THEN                                  -- retry: same answer, no second write
    RETURN QUERY SELECT d.checkout_id, d.decision, d.reasons, d.approved_discount, d.approved_fee_waived,
                        d.latency_ms, TRUE FROM risk.checkout_decisions d WHERE d.checkout_id = v_id;
    RETURN;
  END IF;

  co := jsonb_populate_record(NULL::checkouts, p);
  co.created_at := coalesce(co.created_at, clock_timestamp());
  co.updated_at := now();
  INSERT INTO checkouts SELECT (co).*;

  SELECT e.decision, e.reasons INTO v_d, v_r FROM risk.evaluate_checkout(co.checkout_id) e;
  v_disc := CASE v_d WHEN 'DECLINE' THEN 0 WHEN 'CAP_PROMO' THEN round(co.promo_discount / 2, 2)
                     ELSE co.promo_discount END;
  v_fee  := CASE WHEN v_d IN ('DECLINE', 'DROP_FREE_DELIVERY') THEN 0 ELSE co.fee_waived END;
  v_ms := round((extract(epoch FROM clock_timestamp() - t0) * 1000)::NUMERIC, 3);
  INSERT INTO risk.checkout_decisions VALUES (co.checkout_id, co.created_at, v_d, v_r, v_disc, v_fee, v_ms, now());
  RETURN QUERY SELECT co.checkout_id, v_d, v_r, v_disc, v_fee, v_ms, FALSE;
END $$;

-- ============ replay: what would today's rules do on past checkouts? (use on a branch) ============
CREATE OR REPLACE FUNCTION risk.replay_rules(p_hours INT DEFAULT 24, p_limit INT DEFAULT 5000)
RETURNS TABLE (decision TEXT, checkouts BIGINT, abuse BIGINT, honest_customers BIGINT)
LANGUAGE sql STABLE AS $$
  WITH recent AS (
    SELECT c.checkout_id, c.user_id FROM checkouts c
    WHERE c.created_at > (SELECT max(created_at) FROM checkouts) - make_interval(hours => p_hours)
    ORDER BY c.created_at DESC LIMIT p_limit),
  e AS (SELECT r.*, x.decision FROM recent r CROSS JOIN LATERAL risk.evaluate_checkout(r.checkout_id) x)
  SELECT e.decision, count(*), count(t.checkout_id),
         count(DISTINCT e.user_id) FILTER (WHERE t.checkout_id IS NULL)
  FROM e LEFT JOIN sim.ground_truth t USING (checkout_id)
  GROUP BY 1 ORDER BY 1
$$;
