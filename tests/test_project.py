import io
import json
from concurrent.futures import ThreadPoolExecutor

import pandas as pd

import features
import model
import simulator
from conftest import END


def test_same_seed_same_data(data):
    again = simulator.generate_history(simulator.build_world(3000, 100, seed=1), days=45, target=30_000, seed=1, end=END)
    pd.testing.assert_frame_equal(data["checkouts"], again["checkouts"])


def test_keys_and_time_order(data):
    co, ev, users = data["checkouts"], data["order_events"], data["users"]
    assert co.checkout_id.is_unique and ev.event_id.is_unique and users.user_id.is_unique
    joined = co.merge(users[["user_id", "signup_ts"]], on="user_id")
    assert (joined.created_at >= joined.signup_ts).all()
    after = ev.merge(co[["checkout_id", "created_at"]], on="checkout_id")
    assert (after.event_ts > after.created_at).all()


def test_abuse_rate_and_lookalikes(data):
    rate = len(data["sim.ground_truth"]) / len(data["checkouts"])
    assert 0.02 < rate < 0.08, rate
    users_per_device = data["checkouts"].groupby("device_id").user_id.nunique()
    assert users_per_device[users_per_device.index.str.startswith("DF")].max() >= 2


def test_bulk_and_live_features_match(pg):
    """The same definition, run for all rows and one row at a time, must agree."""
    bulk = pg.psql(f"SELECT to_jsonb(x) FROM ({features.render('postgres')}) x "
                   "WHERE checkout_id IN (SELECT checkout_id FROM checkouts ORDER BY md5(checkout_id) LIMIT 40);")
    rows = [json.loads(line) for line in bulk.splitlines()]
    assert len(rows) == 40
    for row in rows:
        live = json.loads(pg.psql(f"SELECT risk.checkout_features('{row['checkout_id']}');"))
        assert live == row


def test_features_ignore_the_future(pg):
    cid = pg.psql("SELECT checkout_id FROM checkouts ORDER BY created_at OFFSET 5000 LIMIT 1;")
    before = pg.psql(f"SELECT risk.checkout_features('{cid}');")
    after = pg.psql(f"""BEGIN;
      DELETE FROM order_events WHERE event_ts >= (SELECT created_at FROM checkouts WHERE checkout_id = '{cid}');
      SELECT risk.checkout_features('{cid}');
      ROLLBACK;""")
    assert json.loads(before) == json.loads(after)


def _payload(n, user="U000001", device="D-TEST", promo="SAVE60", key=None):
    return json.dumps({
        "checkout_id": f"T{n}", "idempotency_key": key or f"T{n}", "user_id": user, "device_id": device,
        "ip_address": "10.9.9.1", "ip_subnet": "10.9.9", "delivery_address_hash": "a", "billing_address_hash": "a",
        "zone_id": "Z1", "restaurant_id": "R0000", "item_count": 2, "cart_value": 400, "delivery_fee": 39,
        "promo_code": promo, "promo_discount": 60, "fee_waived": 39, "surge_multiplier": 1,
        "payment_method": "UPI", "payment_is_new": False, "wallet_balance": 0, "free_delivery_credits": 0})


def test_retry_is_idempotent(pg):
    call = f"SELECT checkout_id, decision, duplicate FROM risk.authorize_checkout('{_payload(1, key='same')}');"
    first = pg.psql(call).split("|")
    second = pg.psql(call.replace('"checkout_id": "T1"', '"checkout_id": "T2"')).split("|")
    assert first[:2] == second[:2] and second[2] == "t"
    assert pg.psql("SELECT count(*) FROM checkouts WHERE idempotency_key = 'same';") == "1"


def test_simultaneous_attempts_are_counted(pg):
    """Without the per-user lock, parallel attempts would not see each other."""
    def go(i):
        payload = _payload(100 + i, user="U000002", device="D-PAR")
        pg.psql(f"BEGIN; SELECT * FROM risk.authorize_checkout('{payload}'); SELECT pg_sleep(0.1); COMMIT;")
    with ThreadPoolExecutor(8) as pool:
        list(pool.map(go, range(8)))
    stepped = pg.psql("SELECT count(*) FROM risk.checkout_decisions d JOIN checkouts c USING (checkout_id) "
                      "WHERE c.device_id = 'D-PAR' AND d.reasons LIKE '%attempts in 5 minutes%';")
    assert int(stepped) == 4          # attempts 5 to 8


def test_referral_ring_is_declined(pg):
    out = []
    for i in range(6):
        payload = _payload(200 + i, user=f"U{10 + i:06d}", device="D-RING", promo="WELCOME100")
        out.append(pg.psql(f"SELECT decision FROM risk.authorize_checkout('{payload}');"))
    assert out[0] in ("ALLOW", "STEP_UP") and out[-1] == "DECLINE", out


def test_model_trains_and_is_not_perfect(pg, data):
    csv = pg.psql(f"COPY ({features.render('postgres', scope=chr(99) + 'heckout_id LIKE ' + chr(39) + 'C%' + chr(39))}) "
                  "TO STDOUT WITH (FORMAT csv, HEADER)", stdin="")
    df = pd.read_csv(io.StringIO(csv))
    df["created_at"] = pd.to_datetime(df.created_at, utc=True, format="ISO8601")
    seen = data["order_events"].query("event_type == 'CLAWED_BACK'").checkout_id
    df["label"] = df.checkout_id.isin(seen).astype(int)
    df["truth"] = df.checkout_id.isin(data["sim.ground_truth"].checkout_id).astype(int)
    df = df[df.created_at < df.created_at.max() - pd.Timedelta(days=10)]
    fitted, threshold, metrics = model.train(df)
    print("\nmetrics", {k: round(v, 3) for k, v in metrics.items()}, "threshold", round(threshold, 3))
    base = df.truth.mean()
    assert metrics["truth_avg_precision"] > 3 * base
    assert metrics["truth_avg_precision"] < 0.95, "data is too easy"
    assert len(model.reasons(fitted, df.head(20))) == 20


def test_app_queries_run(pg):
    import queries
    for name in dir(queries):
        sql = getattr(queries, name)
        if not name.isupper():
            continue
        params = {"REVIEW": ["'C000000001'", "'abuse'"], "BLOCK": ["'U000001'", "'t'"], "DISMISS": ["'U000001'"],
                  "UNBLOCK": ["'user'", "'U000001'"], "SAVE_RULE": ["4", "'device_accounts_decline'"]}
        for p in params.get(name, []):
            sql = sql.replace("%s", p, 1)
        pg.psql(f"BEGIN; {sql}; ROLLBACK;")
