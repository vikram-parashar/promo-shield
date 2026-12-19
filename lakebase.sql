CREATE OR REPLACE FUNCTION set_updated_at() RETURNS trigger AS $$
BEGIN NEW.updated_at := now(); RETURN NEW; END; $$ LANGUAGE plpgsql;

CREATE TABLE IF NOT EXISTS users (
  user_id             TEXT PRIMARY KEY,
  customer_age        INT,
  customer_location   TEXT,
  account_age_days    INT NOT NULL DEFAULT 0,
  shipping_address    TEXT,
  billing_address     TEXT,
  promo_checkouts_30d INT NOT NULL DEFAULT 0,
  total_checkouts_30d INT NOT NULL DEFAULT 0,
  cancel_count_30d    INT NOT NULL DEFAULT 0,
  status              TEXT NOT NULL DEFAULT 'active',
  created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS devices (
  device_id           TEXT PRIMARY KEY,
  user_id             TEXT NOT NULL,
  device_type         TEXT NOT NULL,
  ip_address          INET,
  ip_subnet_24        TEXT,
  first_seen_at       TIMESTAMPTZ NOT NULL,
  last_seen_at        TIMESTAMPTZ NOT NULL,
  created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_dev_subnet ON devices(ip_subnet_24, last_seen_at);

CREATE TABLE IF NOT EXISTS zones (
  zone_id              TEXT PRIMARY KEY,
  region_name          TEXT NOT NULL,
  active_riders        INT NOT NULL DEFAULT 15,
  pending_orders       INT NOT NULL DEFAULT 5,
  weather_factor       NUMERIC(4,2) NOT NULL DEFAULT 1.0,
  surge_multiplier     NUMERIC(4,2) NOT NULL DEFAULT 1.0,
  free_delivery_thresh NUMERIC(10,2) NOT NULL DEFAULT 199.00,
  promo_min_cart       NUMERIC(10,2) NOT NULL DEFAULT 150.00,
  updated_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS transactions (
  txn_id               TEXT PRIMARY KEY,
  txn_ts               TIMESTAMPTZ NOT NULL,
  txn_hour             INT NOT NULL,
  user_id              TEXT NOT NULL,
  zone_id              TEXT NOT NULL,
  device_id            TEXT NOT NULL,
  ip_address           INET,
  payment_method       TEXT NOT NULL,
  product_category     TEXT NOT NULL,
  quantity             INT NOT NULL DEFAULT 1,
  amount               NUMERIC(12,2) NOT NULL,
  promo_code           TEXT,
  promo_discount       NUMERIC(10,2) NOT NULL DEFAULT 0,
  delivery_waived      NUMERIC(10,2) NOT NULL DEFAULT 0,
  shipping_address     TEXT,
  billing_address      TEXT,
  address_mismatch     BOOLEAN NOT NULL DEFAULT FALSE,
  status               TEXT NOT NULL DEFAULT 'COMPLETED',
  created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_txn_user_ts   ON transactions(user_id, txn_ts);
CREATE INDEX IF NOT EXISTS ix_txn_device_ts ON transactions(device_id, txn_ts);
CREATE INDEX IF NOT EXISTS ix_txn_zone_ts   ON transactions(zone_id, txn_ts);

CREATE TABLE IF NOT EXISTS complaints (
  complaint_id         TEXT PRIMARY KEY,
  txn_id               TEXT NOT NULL,
  user_id              TEXT NOT NULL,
  raised_at            TIMESTAMPTZ NOT NULL,
  channel              TEXT NOT NULL,
  message              TEXT NOT NULL,
  created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE SCHEMA IF NOT EXISTS sim;
CREATE TABLE IF NOT EXISTS sim.fraud_truth (
  txn_id               TEXT PRIMARY KEY,
  is_fraudulent        INT NOT NULL DEFAULT 0,
  pattern              TEXT NOT NULL,
  incident_id          TEXT NOT NULL,
  created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS sim.settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);

CREATE SCHEMA IF NOT EXISTS risk;
CREATE SCHEMA IF NOT EXISTS serving;

CREATE TABLE IF NOT EXISTS risk.rules (
  rule_key             TEXT PRIMARY KEY,
  value                NUMERIC NOT NULL,
  description          TEXT NOT NULL,
  updated_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);
INSERT INTO risk.rules (rule_key, value, description) VALUES
  ('max_txn_10m',              6,     'Step up if user attempts this many checkouts in 10 minutes'),
  ('device_ring_users_7d',     3,     'Cap promo if device is shared across this many users in 7 days'),
  ('new_device_promo_amount',  1500,  'Cap promo above this amount on an unseen device'),
  ('surge_throttle_threshold', 1.6,   'Drop free delivery when zone surge meets or exceeds this value'),
  ('address_mismatch_cap',     1,     '1 = cap promo when shipping != billing with promo')
ON CONFLICT (rule_key) DO NOTHING;

CREATE TABLE IF NOT EXISTS risk.entity_blocklist (
  entity_type          TEXT NOT NULL,
  entity_value         TEXT NOT NULL,
  reason               TEXT NOT NULL,
  added_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (entity_type, entity_value)
);

CREATE TABLE IF NOT EXISTS risk.promo_decisions (
  decision_id          BIGSERIAL PRIMARY KEY,
  decided_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
  user_id              TEXT NOT NULL,
  zone_id              TEXT NOT NULL,
  device_id            TEXT,
  promo_code           TEXT,
  amount               NUMERIC(12,2) NOT NULL,
  decision             TEXT NOT NULL,
  reasons              TEXT[] NOT NULL,
  latency_ms           NUMERIC(8,3),
  txn_id               TEXT,
  created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_decisions_txn ON risk.promo_decisions(txn_id);

CREATE TABLE IF NOT EXISTS risk.case_reviews (
  txn_id               TEXT PRIMARY KEY,
  verdict              TEXT NOT NULL CHECK (verdict IN ('genuine', 'fraud')),
  reviewed_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
  created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS risk.account_reviews (
  user_id              TEXT PRIMARY KEY,
  verdict              TEXT NOT NULL CHECK (verdict = 'cleared'),
  reviewed_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

DO $$
DECLARE t TEXT;
BEGIN
  FOREACH t IN ARRAY ARRAY['users','devices','zones','transactions','complaints',
                           'risk.promo_decisions','risk.case_reviews','sim.fraud_truth'] LOOP
    EXECUTE format('DROP TRIGGER IF EXISTS trg_updated ON %s', t);
    EXECUTE format('CREATE TRIGGER trg_updated BEFORE UPDATE ON %s FOR EACH ROW EXECUTE FUNCTION set_updated_at()', t);
    EXECUTE format('CREATE INDEX IF NOT EXISTS %s ON %s(updated_at)', 'ix_upd_' || replace(t, '.', '_'), t);
  END LOOP;
END $$;

CREATE OR REPLACE FUNCTION risk.evaluate_checkout(
  p_user TEXT, p_zone TEXT, p_amount NUMERIC, p_promo TEXT, p_device TEXT,
  p_addr_mismatch BOOLEAN DEFAULT FALSE, p_at TIMESTAMPTZ DEFAULT now()
) RETURNS TABLE (decision TEXT, reasons TEXT[])
LANGUAGE plpgsql STABLE AS $$
DECLARE
  r JSONB;
  v_status TEXT; v_tier TEXT; v_score INT;
  v_cnt_10m INT; v_dev_users INT; v_surge NUMERIC;
  v_decision TEXT := 'ALLOW';
  v_reasons TEXT[] := ARRAY[]::TEXT[];
BEGIN
  SELECT jsonb_object_agg(rule_key, value) INTO r FROM risk.rules;

  SELECT u.status INTO v_status FROM users u WHERE u.user_id = p_user;
  IF v_status = 'blocked' THEN
    RETURN QUERY SELECT 'DECLINE'::TEXT, ARRAY['Account blocked'::TEXT]; RETURN;
  END IF;
  IF EXISTS (
    SELECT 1 FROM risk.entity_blocklist b
    WHERE (b.entity_type = 'user' AND b.entity_value = p_user)
       OR (b.entity_type = 'device' AND b.entity_value = p_device)
  ) THEN
    RETURN QUERY SELECT 'DECLINE'::TEXT, ARRAY['Entity blocklisted'::TEXT]; RETURN;
  END IF;

  IF to_regclass('serving.promo_account_risk') IS NOT NULL
     AND NOT EXISTS (SELECT 1 FROM risk.account_reviews a WHERE a.user_id = p_user AND a.verdict = 'cleared') THEN
    EXECUTE 'SELECT risk_tier, risk_score FROM serving.promo_account_risk WHERE user_id = $1'
      INTO v_tier, v_score USING p_user;
    IF v_tier = 'high' THEN
      RETURN QUERY SELECT 'DECLINE'::TEXT, ARRAY[format('Model high risk (%s/100)', v_score)]; RETURN;
    ELSIF v_tier = 'medium' AND p_promo IS NOT NULL THEN
      v_decision := 'CAP_PROMO';
      v_reasons := v_reasons || format('Model medium risk (%s/100)', v_score);
    END IF;
  END IF;

  SELECT count(*) INTO v_cnt_10m FROM transactions t
   WHERE t.user_id = p_user AND t.txn_ts >= p_at - interval '10 minutes' AND t.txn_ts < p_at;
  SELECT count(DISTINCT d.user_id) INTO v_dev_users FROM devices d
   WHERE d.device_id = p_device AND d.last_seen_at >= p_at - interval '7 days';
  SELECT z.surge_multiplier INTO v_surge FROM zones z WHERE z.zone_id = p_zone;

  IF v_cnt_10m >= (r->>'max_txn_10m')::NUMERIC THEN
    v_decision := 'STEP_UP';
    v_reasons := v_reasons || format('%s checkouts in 10m', v_cnt_10m);
  END IF;
  IF p_promo IS NOT NULL AND (v_dev_users >= (r->>'device_ring_users_7d')::NUMERIC
     OR (p_addr_mismatch AND (r->>'address_mismatch_cap')::NUMERIC = 1)
     OR (NOT EXISTS (SELECT 1 FROM devices d WHERE d.device_id = p_device AND d.user_id = p_user)
         AND p_amount >= (r->>'new_device_promo_amount')::NUMERIC)) THEN
    v_decision := CASE WHEN v_decision = 'DECLINE' THEN 'DECLINE' ELSE 'CAP_PROMO' END;
    v_reasons := v_reasons || 'Promo abuse signal on checkout';
  END IF;
  IF COALESCE(v_surge, 1.0) >= (r->>'surge_throttle_threshold')::NUMERIC AND v_decision = 'ALLOW' THEN
    v_decision := 'DROP_FREE_DELIVERY';
    v_reasons := v_reasons || format('Surge %sx in %s', v_surge, p_zone);
  END IF;

  RETURN QUERY SELECT v_decision, v_reasons;
END $$;

CREATE OR REPLACE FUNCTION risk.authorize_checkout(
  p_user TEXT, p_zone TEXT, p_amount NUMERIC, p_promo TEXT, p_device TEXT, p_addr_mismatch BOOLEAN DEFAULT FALSE
) RETURNS TABLE (decision TEXT, reasons TEXT[], decision_id BIGINT, latency_ms NUMERIC)
LANGUAGE plpgsql VOLATILE AS $$
DECLARE t0 TIMESTAMPTZ := clock_timestamp(); v_d TEXT; v_r TEXT[]; v_id BIGINT; v_ms NUMERIC;
BEGIN
  SELECT e.decision, e.reasons INTO v_d, v_r
  FROM risk.evaluate_checkout(p_user, p_zone, p_amount, p_promo, p_device, p_addr_mismatch) e;
  v_ms := round((extract(epoch FROM clock_timestamp() - t0) * 1000)::NUMERIC, 3);
  INSERT INTO risk.promo_decisions (user_id, zone_id, device_id, promo_code, amount, decision, reasons, latency_ms)
  VALUES (p_user, p_zone, p_device, p_promo, p_amount, v_d, v_r, v_ms)
  RETURNING promo_decisions.decision_id INTO v_id;
  RETURN QUERY SELECT v_d, v_r, v_id, v_ms;
END $$;
