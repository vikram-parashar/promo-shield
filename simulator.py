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


def build_world(n_users=30_000, n_restaurants=800, seed=42):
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
