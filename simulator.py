"""A fake food delivery business in Gurgaon. All values are invented for the simulation.

  build_world / generate_history   pure numpy + pandas, no database
  seed_database                    COPY the history into Lakebase
  Streamer                         live checkouts that go through the guard
"""
import datetime as dt
import hashlib
import time

import numpy as np
import pandas as pd

UTC = dt.timezone.utc
IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
DAY = 86400

ZONES = {"Z1": "Cyber City / DLF", "Z2": "Golf Course Road", "Z3": "Sohna Road",
         "Z4": "Sector 56-57", "Z5": "Old Gurgaon"}
FIRST = ("Aarav Vivaan Aditya Arjun Kabir Rohan Ishaan Rahul Nikhil Manish Ananya Diya Priya Riya Kavya "
         "Sneha Neha Pooja Meera Simran").split()
LAST = "Sharma Verma Gupta Yadav Malik Singh Khanna Chopra Bansal Arora Jain Mehta Kapoor Nair Iyer".split()
CATEGORIES = {"north_indian": (0.22, 380), "biryani": (0.20, 340), "pizza": (0.28, 460),
              "chinese": (0.25, 320), "cafe": (0.30, 290), "healthy": (0.24, 420)}
PROMOS = [("WELCOME100", "FIRST_ORDER", 199, 100), ("REFER75", "REFERRAL", 199, 75),
          ("SAVE60", "FLAT", 349, 60), ("FREEDEL", "FREE_DELIVERY", 249, 0)]
HOURS = np.array([3, 2, 1, .3, .2, .2, .5, 1.5, 3, 3, 3, 5, 9, 9, 5, 3, 3, 4, 6, 10, 11, 9, 6, 4], float)
HOURS /= HOURS.sum()

# planted behaviour: how many groups per 30,000 users
ABUSE = ["referral_ring", "address_farm", "promo_burst", "basket_gamer", "quiet_abuser"]
LOOKALIKE = ["family_device", "hostel_address", "flaky_network", "honest_topup"]


def _hash(text):
    return hashlib.sha1(text.encode()).hexdigest()[:16]


def build_world(n_users=30_000, n_restaurants=800, seed=42)  # TODO: tune, still produces dup checkout ids:
    rng = np.random.default_rng(seed)
    zone_ids = np.array(list(ZONES))
    zone = rng.choice(zone_ids, n_users)
    users = pd.DataFrame({
        "user_id": [f"U{i:06d}" for i in range(n_users)],
        "full_name": [f"{a} {b}" for a, b in zip(rng.choice(FIRST, n_users), rng.choice(LAST, n_users))],
        "phone": [f"+919{x:09d}" for x in rng.integers(0, 10**9, n_users)],
        "referral_code": [f"R{i:06d}" for i in range(n_users)],
        "referred_by": None,
        "home_zone_id": zone,
    })
    users["device"] = [f"D{i:06d}" for i in range(n_users)]
    users["address"] = [_hash(f"addr{i}") for i in range(n_users)]
    # mobile carrier NAT: many strangers share a limited pool of subnets
    users["subnet"] = [f"10.{x // 250}.{x % 250}" for x in rng.integers(0, max(n_users // 15, 1), n_users)]
    users["signup_age"] = rng.uniform(1, 600, n_users) * DAY      # seconds before the END of history
    users["scenario"] = "normal"

    # carve out non-overlapping groups
    order = rng.permutation(n_users)
    cursor = 0
    scale = n_users / 30_000

    def take(n):
        nonlocal cursor
        picked = order[cursor:cursor + n]
        cursor += n
        return picked

    def groups(name, count, lo, hi):
        for g in range(max(1, int(count * scale))):
            m = take(int(rng.integers(lo, hi + 1)))
            if len(m):
                users.loc[m, "scenario"] = name
                yield g, m

    for g, m in groups("referral_ring", 110, 4, 8):
        users.loc[m, "device"] = rng.choice([f"DR{g:04d}a", f"DR{g:04d}b"], len(m), p=[.75, .25])
        users.loc[m, "address"] = _hash(f"ring{g}")
        users.loc[m, "subnet"] = f"172.16.{g % 250}"
        users.loc[m, "referred_by"] = users.referral_code.iloc[m[0]]
        start = rng.uniform(5, 80) * DAY
        users.loc[m, "signup_age"] = start - rng.uniform(0, 3, len(m)) * DAY
    for g, m in groups("address_farm", 30, 10, 18):
        users.loc[m, "address"] = _hash(f"farm{g}")
        users.loc[m, "signup_age"] = rng.uniform(2, 85, len(m)) * DAY
    for _, m in groups("promo_burst", 250, 1, 1):
        users.loc[m, "signup_age"] = rng.uniform(2, 120, 1) * DAY
    for _ in groups("basket_gamer", 450, 1, 1):
        pass
    for _, m in groups("quiet_abuser", 200, 1, 1):
        users.loc[m, "signup_age"] = rng.uniform(5, 90, 1) * DAY
    for g, m in groups("family_device", 600, 2, 3):
        users.loc[m, "device"] = f"DF{g:04d}"
        users.loc[m, "address"] = _hash(f"fam{g}")
    for g, m in groups("hostel_address", 50, 12, 30):
        users.loc[m, "address"] = _hash(f"pg{g}")
        users.loc[m, "subnet"] = f"192.168.{g % 250}"
    for _ in groups("flaky_network", 500, 1, 1):
        pass
    for _ in groups("honest_topup", 900, 1, 1):
        pass

    restaurants = pd.DataFrame({"restaurant_id": [f"R{i:04d}" for i in range(n_restaurants)]})
    cats = rng.choice(list(CATEGORIES), n_restaurants)
    restaurants["name"] = [f"{c.replace('_', ' ').title()} House {i}" for i, c in enumerate(cats)]
    restaurants["zone_id"] = zone_ids[np.arange(n_restaurants) % len(zone_ids)]
    restaurants["category"] = cats
    restaurants["margin_rate"] = [CATEGORIES[c][0] for c in cats]
    restaurants["free_delivery_threshold"] = rng.choice([199, 249, 299], n_restaurants)
    promos = pd.DataFrame(PROMOS, columns=["promo_code", "promo_type", "min_cart", "discount"])
    return {"users": users, "restaurants": restaurants, "promos": promos}


def _supply(rng, start, end):
    """One row per zone every 5 minutes. Rain and meal peaks raise demand and thin out riders."""
    ts = np.arange(start, end, 300.0)
    hour = ((ts + 19800) // 3600 % 24).astype(int)
    frames = []
    rain = np.repeat(np.where(rng.random(len(ts) // 36 + 1) < 0.12, rng.gamma(2, 3, len(ts) // 36 + 1), 0), 36)[:len(ts)]
    for z in ZONES:
        demand = HOURS[hour] * 24 * 14 * (1 + rain / 20)
        frames.append(pd.DataFrame({"zone_id": z, "ts": ts, "pending_orders": rng.poisson(demand),
                                    "active_riders": rng.poisson(np.maximum(16 - rain / 2, 5)),
                                    "rain_mm": rain.round(1)}))
    s = pd.concat(frames, ignore_index=True)
    bad = rng.choice(len(s), max(1, len(s) // 5000), replace=False)     # sensor glitches, for quarantine
    s.loc[bad, "active_riders"] = -1
    s["snapshot_id"] = [f"S{i:08d}" for i in range(len(s))]
    return s


def generate_history(world, days=90, target=500_000, seed=42, end=None):
    rng = np.random.default_rng(seed + 1)
    end = float(end or time.time())
    start = end - days * DAY
    u, rest = world["users"], world["restaurants"]
    n = len(u)
    scen = u.scenario.to_numpy()
    signup = end - u.signup_age.to_numpy()

    # ---- who checks out, and when ----
    active_from = np.maximum(signup, start)
    weight = rng.lognormal(0, 0.8, n) * np.maximum(end - active_from, 0) / (end - start)
    who = rng.choice(n, target, p=weight / weight.sum())
    day = np.floor(active_from[who] + rng.random(target) * (end - active_from[who]))
    midnight_ist = day - ((day + 19800) % DAY)
    ts = midnight_ist + rng.choice(24, target, p=HOURS) * 3600 + rng.uniform(0, 3600, target)
    ok = (ts > active_from[who]) & (ts < end)
    who, ts = who[ok], ts[ok]

    # every new or abusive account places an order right after signing up
    fresh = np.where((signup >= start) | np.isin(scen, ["referral_ring", "address_farm", "quiet_abuser"]))[0]
    first_ts = np.clip(np.maximum(signup[fresh], start) + rng.uniform(120, 3 * 3600, len(fresh)), None, end - 1)
    who, ts = np.concatenate([who, fresh]), np.concatenate([ts, first_ts])

    # retry bursts: abusers hammer promos; honest users on a bad network also retry
    for name, share, extra in (("promo_burst", .5, 6), ("flaky_network", .15, 3)):
        base = np.where((scen[who] == name) & (rng.random(len(who)) < share))[0]
        rep = np.repeat(base, rng.integers(2, extra + 1, len(base)))
        who = np.concatenate([who, who[rep]])
        ts = np.concatenate([ts, np.minimum(ts[rep] + rng.uniform(5, 240, len(rep)), end - 0.5)])

    order = np.argsort(ts, kind="stable")
    who, ts = who[order], ts[order]
    m = len(who)
    s = scen[who]
    age = ts - signup[who]
    is_first = ~pd.Series(who).duplicated().to_numpy() & (signup[who] >= start)

    # ---- cart and promo ----
    ri = rng.integers(0, len(rest), m)
    thresh = rest.free_delivery_threshold.to_numpy(float)[ri]
    base = np.array([CATEGORIES[c][1] for c in rest.category])[ri]
    cart = np.round(np.clip(base * rng.lognormal(0, 0.35, m), 80, 2500), 0)
    hug = ((s == "basket_gamer") & (rng.random(m) < .7)) | ((s == "honest_topup") & (rng.random(m) < .5)) \
        | (rng.random(m) < .03)
    cart = np.where(hug, thresh + rng.integers(0, 25, m), cart)

    code = np.full(m, None, dtype=object)
    r = rng.random(m)
    code[r < .12] = "SAVE60"
    code[(r >= .12) & (r < .22)] = "FREEDEL"
    code[is_first & (rng.random(m) < .7)] = "WELCOME100"
    ring = (s == "referral_ring") & (age < 14 * DAY)
    code[ring] = rng.choice(["WELCOME100", "REFER75"], ring.sum())
    code[(s == "address_farm") & (age < 10 * DAY)] = "WELCOME100"
    code[(s == "quiet_abuser") & (age < 20 * DAY)] = "WELCOME100"
    burst = (s == "promo_burst") & (rng.random(m) < .7)
    code[burst] = rng.choice(["SAVE60", "WELCOME100"], burst.sum())
    promo = world["promos"].set_index("promo_code")
    min_cart = promo.min_cart.reindex(code).fillna(0).to_numpy(float)
    cart = np.maximum(cart, np.where(pd.notna(code), min_cart + rng.integers(0, 40, m), cart))
    discount = promo.discount.reindex(code).fillna(0).to_numpy(float)
    fee = rng.choice([29.0, 39.0, 49.0], m)
    waived = np.where((cart >= thresh) | (code == "FREEDEL"), fee, 0.0)

    # ---- supply at that moment drives surge ----
    zone = rest.zone_id.to_numpy()[ri]
    supply = _supply(rng, start - 3600, end)
    look = supply[supply.active_riders >= 0].assign(t=lambda d: d.pending_orders / d.active_riders.clip(lower=1))
    joined = pd.merge_asof(pd.DataFrame({"ts": ts, "zone_id": zone}), look[["ts", "zone_id", "t"]].sort_values("ts"),
                           on="ts", by="zone_id")
    tension = joined.t.fillna(0).to_numpy()
    surge = np.select([tension > 2.5, tension > 1.5, tension > 1.0], [1.5, 1.3, 1.15], 1.0)

    device = u.device.to_numpy()[who]
    address = u.address.to_numpy()[who]
    billing = np.where(rng.random(m) < .06, np.array([_hash(f"bill{i}") for i in range(500)])[rng.integers(0, 500, m)], address)
    subnet = u.subnet.to_numpy()[who]
    checkout_id = np.array([f"C{i:09d}" for i in range(m)])
    pay = rng.choice(["UPI", "CARD", "COD", "WALLET"], m, p=[.62, .15, .15, .08])
    to_ts = lambda x: pd.to_datetime(x, unit="s", utc=True)

    checkouts = pd.DataFrame({
        "checkout_id": checkout_id, "idempotency_key": [f"hist-{c}" for c in checkout_id],
        "user_id": u.user_id.to_numpy()[who], "device_id": device,
        "ip_address": [f"{a}.{b}" for a, b in zip(subnet, rng.integers(1, 255, m))], "ip_subnet": subnet,
        "delivery_address_hash": address, "billing_address_hash": billing, "zone_id": zone,
        "restaurant_id": rest.restaurant_id.to_numpy()[ri], "item_count": np.clip((cart // 150).astype(int), 1, 12),
        "cart_value": cart, "delivery_fee": fee, "promo_code": code, "promo_discount": discount,
        "fee_waived": waived, "surge_multiplier": surge, "payment_method": pay,
        "payment_is_new": rng.random(m) < np.where(age < 7 * DAY, .5, .05),
        "wallet_balance": np.round(rng.exponential(60, m), 2), "free_delivery_credits": rng.poisson(.6, m),
        "created_at": to_ts(ts)})

    # ---- which checkouts are abuse (the hidden truth) ----
    subsidy = (discount > 0) | (waived > 0)
    abuse = subsidy & (
        ((s == "referral_ring") & np.isin(code, ["WELCOME100", "REFER75"]))
        | ((s == "address_farm") & (code == "WELCOME100"))
        | ((s == "quiet_abuser") & (code == "WELCOME100"))
        | ((s == "promo_burst") & pd.notna(code))
        | ((s == "basket_gamer") & hug & (rng.random(m) < .6)))
    truth = pd.DataFrame({"checkout_id": checkout_id[abuse], "scenario": s[abuse]})

    # ---- what happened next ----
    p_abandon = np.where((s == "promo_burst") | (s == "flaky_network"), .35, .08) + (surge > 1) * .05
    p_cancel = np.where(s == "basket_gamer", .40, np.where(abuse, .15, .05)) + (surge > 1) * .02
    roll = rng.random(m)
    first_event = np.where(roll < p_abandon, "ABANDONED", "PLACED")
    cancelled = (first_event == "PLACED") & (rng.random(m) < p_cancel)
    delivered = (first_event == "PLACED") & ~cancelled
    events = []

    def emit(mask, kind, lo, hi):
        idx = np.where(mask)[0]
        events.append(pd.DataFrame({"checkout_id": checkout_id[idx], "event_type": kind,
                                    "t": ts[idx] + rng.uniform(lo, hi, len(idx))}))

    emit(first_event == "PLACED", "PLACED", 1, 20)
    emit(first_event == "ABANDONED", "ABANDONED", 30, 600)
    emit(cancelled, "CANCELLED", 60, 900)
    emit(delivered, "DELIVERED", 1200, 3600)
    emit(delivered & (rng.random(m) < np.where(s == "basket_gamer", .15, .015)), "REFUNDED", 3600, 2 * DAY)
    emit(abuse & delivered & (rng.random(m) < .75), "CLAWED_BACK", 2 * DAY, 9 * DAY)   # not all abuse is caught
    emit(pd.notna(code) & (rng.random(m) < np.where(s == "promo_burst", .45, .02)), "PROMO_REJECTED", 1, 5)
    ev = pd.concat(events, ignore_index=True)
    ev = ev[ev.t < end].sort_values("t").reset_index(drop=True)
    ev["event_id"] = [f"E{i:09d}" for i in range(len(ev))]
    ev["event_ts"] = to_ts(ev.t.to_numpy())

    users_df = u[["user_id", "full_name", "phone", "referral_code", "referred_by", "home_zone_id"]].copy()
    users_df["signup_ts"] = to_ts(signup)
    supply["snapshot_ts"] = to_ts(supply.ts.to_numpy())
    return {
        "users": users_df, "restaurants": rest, "promos": world["promos"], "checkouts": checkouts,
        "order_events": ev[["event_id", "checkout_id", "event_type", "event_ts"]],
        "zone_supply_snapshots": supply[["snapshot_id", "zone_id", "snapshot_ts", "pending_orders",
                                         "active_riders", "rain_mm"]],
        "sim.ground_truth": truth,
    }


def seed_database(connect, n_users, n_restaurants, days, target, seed, log=print):
    """Replace all data with fresh history. COPY is the bulk loader."""
    data = generate_history(build_world(n_users, n_restaurants, seed), days, target, seed)
    with connect(autocommit=False) as conn, conn.cursor() as cur:
        cur.execute("TRUNCATE users, restaurants, promos, checkouts, order_events, zone_supply_snapshots, "
                    "sim.ground_truth, risk.checkout_decisions, risk.case_reviews, risk.account_reviews, "
                    "risk.entity_blocklist, serving.promo_account_risk, serving.flagged_checkouts, "
                    "serving.zone_surge_state CASCADE")
        for table, df in data.items():
            with cur.copy(f"COPY {table} ({', '.join(df.columns)}) FROM STDIN") as cp:
                for row in df.astype(object).where(df.notna(), None).itertuples(index=False, name=None):
                    cp.write_row(row)
            log(f"  {table}: {len(df):,}")
        conn.commit()
    with connect() as conn:
        conn.execute("ANALYZE")
    return {k: len(v) for k, v in data.items()}


class Streamer:
    """Live traffic. Every checkout goes through risk.authorize_checkout()."""

    def __init__(self, connect, seed=None, log=print):
        self.connect, self.log, self.rng = connect, log, np.random.default_rng(seed)
        self.n = 0
        with connect() as conn:
            self.users = [r[0] for r in conn.execute("SELECT user_id FROM users ORDER BY random() LIMIT 2000")]
            self.restaurants = conn.execute(
                "SELECT restaurant_id, zone_id, free_delivery_threshold FROM restaurants").fetchall()

    def payload(self, user_id, device_id=None, promo=None, cart=None, key=None):
        rid, zone, thresh = self.restaurants[int(self.rng.integers(len(self.restaurants)))]
        self.n += 1
        ident = f"L{time.time_ns()}-{self.n}"
        cart = float(cart or self.rng.integers(150, 800))
        discount = {p[0]: p[3] for p in PROMOS}.get(promo, 0)
        address = _hash(f"live-{user_id}")
        subnet = f"10.0.{int(_hash(user_id), 16) % 250}"
        return {"checkout_id": ident, "idempotency_key": key or ident, "user_id": user_id,
                "device_id": device_id or f"DL-{user_id}", "ip_address": subnet + ".7", "ip_subnet": subnet,
                "delivery_address_hash": address, "billing_address_hash": address, "zone_id": zone,
                "restaurant_id": rid, "item_count": max(1, int(cart // 150)), "cart_value": cart,
                "delivery_fee": 39, "promo_code": promo, "promo_discount": discount,
                "fee_waived": 39 if cart >= float(thresh) or promo == "FREEDEL" else 0,
                "surge_multiplier": 1.0, "payment_method": "UPI", "payment_is_new": False,
                "wallet_balance": 50, "free_delivery_credits": 0}

    def send(self, conn, payload):
        """Authorize, then record what happened. Returns the decision row as a dict."""
        from psycopg.types.json import Jsonb
        with conn.transaction(), conn.cursor() as cur:
            cur.execute("SELECT * FROM risk.authorize_checkout(%s)", (Jsonb(payload),))
            out = dict(zip([c.name for c in cur.description], cur.fetchone()))
            if not out["duplicate"]:
                kind = "PROMO_REJECTED" if out["decision"] == "DECLINE" else "PLACED"
                cur.execute("INSERT INTO order_events (event_id, checkout_id, event_type, event_ts) "
                            "VALUES (%s, %s, %s, now())", (f"E-{out['checkout_id']}", out["checkout_id"], kind))
        return out

    def supply_tick(self, conn):
        for z in ZONES:
            conn.execute("INSERT INTO zone_supply_snapshots (snapshot_id, zone_id, snapshot_ts, pending_orders, "
                         "active_riders, rain_mm) VALUES (%s, %s, now(), %s, %s, 0)",
                         (f"SL{time.time_ns()}{z}", z, int(self.rng.poisson(14)), int(self.rng.poisson(12))))

    def referral_ring(self, conn, size=6):
        """Demo: several accounts claim the signup promo from one phone."""
        device = f"DRING-{time.time_ns()}"
        users = self.rng.choice(self.users, size, replace=False)
        return [self.send(conn, self.payload(str(x), device, "WELCOME100", 260)) for x in users]

    def run(self, seconds=600, per_second=3):
        end, last_supply = time.time() + seconds, 0
        with self.connect() as conn:
            while time.time() < end:
                tick = time.time()
                if tick - last_supply > 60:
                    self.supply_tick(conn)
                    last_supply = tick
                for _ in range(int(self.rng.poisson(per_second))):
                    promo = str(self.rng.choice(["", "SAVE60", "FREEDEL"], p=[.78, .12, .10])) or None
                    p = self.payload(str(self.rng.choice(self.users)), promo=promo, cart=int(self.rng.integers(350, 800)))
                    self.send(conn, p)
                    if self.rng.random() < .01:        # client retry: must not create a second checkout
                        self.send(conn, p)
                if self.rng.random() < 1 / 120:
                    self.referral_ring(conn)
                    self.log("planted a referral ring")
                time.sleep(max(0, 1 - (time.time() - tick)))
