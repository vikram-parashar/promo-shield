"""Reads Kaggle e-commerce CSV from a UC Volume via Spark to seed Lakebase and stream Promo-Shield checkouts."""
from __future__ import annotations

import datetime as dt
import hashlib
import itertools
import math
import time

import numpy as np
import pandas as pd

from config import KAGGLE_CSV_PATH, KAGGLE_MAX_ROWS, N_ZONES, SEED, read_kaggle_spark

UTC = dt.timezone.utc

COL_MAP = {
    "Transaction ID": "txn_id",
    "Customer ID": "customer_id",
    "Transaction Amount": "amount",
    "Transaction Date": "txn_ts",
    "Payment Method": "payment_method",
    "Product Category": "product_category",
    "Quantity": "quantity",
    "Customer Age": "customer_age",
    "Customer Location": "customer_location",
    "Device Used": "device_used",
    "IP Address": "ip_address",
    "Shipping Address": "shipping_address",
    "Billing Address": "billing_address",
    "Is Fraudulent": "is_fraudulent",
    "Account Age Days": "account_age_days",
    "Transaction Hour": "txn_hour",
}


def _clean(v):
    if v is None or v is pd.NaT or (isinstance(v, float) and math.isnan(v)):
        return None
    return v


def _subnet24(ip: str | None) -> str | None:
    if not ip or "." not in ip:
        return None
    parts = ip.strip().split(".")
    return ".".join(parts[:3]) + ".0/24" if len(parts) == 4 else ip


def _zone_from_loc(loc: str | None, n_zones: int = N_ZONES) -> str:
    h = int(hashlib.md5((loc or "default").encode()).hexdigest(), 16)
    return f"Z{(h % max(1, n_zones)) + 1:04d}"


def load_kaggle_spark(spark, path: str = KAGGLE_CSV_PATH, n_zones: int = N_ZONES, max_rows: int | None = KAGGLE_MAX_ROWS) -> dict[str, pd.DataFrame]:
    sdf = read_kaggle_spark(spark, path=path, max_rows=max_rows)
    df = sdf.toPandas().rename(columns={k: v for k, v in COL_MAP.items() if k in sdf.columns})
    rng = np.random.default_rng(SEED)

    df["txn_ts"] = pd.to_datetime(df["txn_ts"], utc=True, errors="coerce").fillna(pd.Timestamp.now(UTC))
    df["txn_hour"] = pd.to_numeric(df.get("txn_hour", df["txn_ts"].dt.hour), errors="coerce").fillna(0).astype(int)
    df["amount"] = pd.to_numeric(df["amount"], errors="coerce").fillna(0.0).abs()
    df["quantity"] = pd.to_numeric(df.get("quantity", 1), errors="coerce").fillna(1).astype(int)
    df["account_age_days"] = pd.to_numeric(df.get("account_age_days", 0), errors="coerce").fillna(0).astype(int)
    df["is_fraudulent"] = pd.to_numeric(df.get("is_fraudulent", 0), errors="coerce").fillna(0).astype(int)

    df["user_id"] = df["customer_id"].astype(str)
    df["shipping_address"] = df.get("shipping_address", "").astype(str)
    df["billing_address"] = df.get("billing_address", "").astype(str)
    df["address_mismatch"] = df["shipping_address"].str.strip().str.lower() != df["billing_address"].str.strip().str.lower()
    df["ip_address"] = df.get("ip_address", "10.0.0.1").astype(str)
    df["ip_subnet_24"] = df["ip_address"].map(_subnet24)
    df["device_type"] = df.get("device_used", "mobile").astype(str)
    df["device_id"] = [
        f"D{int(hashlib.md5(f'{sub}:{dev}'.encode()).hexdigest()[:8], 16) % 90000 + 1:07d}"
        for sub, dev in zip(df["ip_subnet_24"].fillna("0.0.0.0/24"), df["device_type"])
    ]
    df["zone_id"] = [
        _zone_from_loc(f"{loc}:{h % 4}", n_zones)
        for loc, h in zip(df.get("customer_location", "Unknown").astype(str), df["txn_hour"])
    ]
    promo_mask = rng.random(len(df)) < 0.35
    df["promo_code"] = np.where(promo_mask, rng.choice(["FIRST100", "REF500", "SAVE200", "MEAL150"], len(df)), None)
    df["promo_discount"] = np.where(df["promo_code"].notna(), np.minimum(df["amount"] * 0.15, 200.0).round(2), 0.0)
    df["delivery_waived"] = np.where(df["amount"] >= 199.0, 30.0, 0.0)
    df["status"] = np.where(rng.random(len(df)) < 0.92, "COMPLETED", "CANCELLED")
    now_ts = pd.Timestamp.now(UTC)
    df["created_at"] = df["updated_at"] = now_ts

    users_df = (
        df.sort_values("txn_ts")
        .groupby("user_id", as_index=False)
        .agg(
            customer_age=("customer_age", "last"),
            customer_location=("customer_location", "last"),
            account_age_days=("account_age_days", "max"),
            shipping_address=("shipping_address", "last"),
            billing_address=("billing_address", "last"),
            total_checkouts_30d=("txn_id", "count"),
            promo_checkouts_30d=("promo_code", lambda s: int(s.notna().sum())),
            cancel_count_30d=("status", lambda s: int((s == "CANCELLED").sum())),
        )
    )
    users_df["status"] = "active"
    users_df["created_at"] = users_df["updated_at"] = now_ts

    devices_df = (
        df.sort_values("txn_ts")
        .groupby("device_id", as_index=False)
        .agg(
            user_id=("user_id", "last"),
            device_type=("device_type", "last"),
            ip_address=("ip_address", "first"),
            ip_subnet_24=("ip_subnet_24", "first"),
            first_seen_at=("txn_ts", "min"),
            last_seen_at=("txn_ts", "max"),
        )
    )
    devices_df["created_at"] = devices_df["updated_at"] = now_ts

    zones_df = pd.DataFrame({
        "zone_id": [f"Z{i + 1:04d}" for i in range(n_zones)],
        "region_name": [f"Zone-{i + 1:04d}" for i in range(n_zones)],
        "active_riders": rng.integers(8, 60, n_zones),
        "pending_orders": rng.integers(2, 95, n_zones),
        "weather_factor": rng.choice([1.0, 1.0, 1.2, 1.5, 1.8], n_zones),
        "surge_multiplier": np.round(rng.uniform(1.0, 2.4, n_zones), 2),
        "free_delivery_thresh": 199.0,
        "promo_min_cart": 150.0,
        "updated_at": now_ts,
    })

    tx_cols = [
        "txn_id", "txn_ts", "txn_hour", "user_id", "zone_id", "device_id", "ip_address",
        "payment_method", "product_category", "quantity", "amount", "promo_code",
        "promo_discount", "delivery_waived", "shipping_address", "billing_address",
        "address_mismatch", "status", "created_at", "updated_at",
    ]
    truth_df = pd.DataFrame({
        "txn_id": df["txn_id"],
        "is_fraudulent": df["is_fraudulent"],
        "pattern": np.where(df["is_fraudulent"] == 1, "kaggle_promo_fraud", "legit"),
        "incident_id": np.where(df["is_fraudulent"] == 1, "KAGGLE-SEED", "NONE"),
        "created_at": now_ts,
        "updated_at": now_ts,
    })
    return {"users": users_df, "devices": devices_df, "zones": zones_df, "transactions": df[tx_cols], "sim.fraud_truth": truth_df}


def copy_df(conn, table: str, df: pd.DataFrame, chunk: int = 100_000, log=print) -> None:
    cols = list(df.columns)
    with conn.cursor() as cur:
        for i in range(0, len(df), chunk):
            part = df.iloc[i:i + chunk]
            with cur.copy(f"COPY {table} ({', '.join(cols)}) FROM STDIN") as cp:
                for row in part.itertuples(index=False, name=None):
                    cp.write_row(tuple(_clean(v) for v in row))
    log(f"  {table}: {len(df):,} rows")


def seed_from_kaggle(spark, conn_factory, path: str = KAGGLE_CSV_PATH, n_zones: int = N_ZONES, max_rows: int | None = KAGGLE_MAX_ROWS, log=print) -> dict:
    data = load_kaggle_spark(spark, path=path, n_zones=n_zones, max_rows=max_rows)
    conn = conn_factory()
    with conn.cursor() as cur:
        cur.execute("TRUNCATE users, devices, zones, transactions, complaints, sim.fraud_truth, sim.settings")
        if cur.execute("SELECT to_regclass('risk.promo_decisions')").fetchone()[0]:
            cur.execute("TRUNCATE risk.promo_decisions, risk.entity_blocklist, risk.case_reviews, risk.account_reviews")
    for name in ["users", "devices", "zones", "transactions", "sim.fraud_truth"]:
        copy_df(conn, name, data[name], log=log)
    with conn.cursor() as cur:
        cur.executemany("INSERT INTO sim.settings VALUES (%s, %s)", [("source_path", str(path)), ("n_zones", str(n_zones))])
    conn.execute("ANALYZE")
    conn.close()
    return {k: len(v) for k, v in data.items()}


class Streamer:
    def __init__(self, conn_factory, spark, tps: float = 5.0, seed: int = SEED, log=print, use_guard: bool = True):
        self.conn_factory, self.spark, self.tps, self.log = conn_factory, spark, tps, log
        self.use_guard = use_guard
        self.rng = np.random.default_rng(seed)
        self.conn, self.conn_at = None, 0.0
        self._stop, self.running = False, False
        self.stats = {"checkouts": 0, "fraud_checkouts": 0, "complaints": 0}
        self._pool = None
        self._seq = itertools.count(1)

    def db(self):
        if self.conn is None or self.conn.closed or time.time() - self.conn_at > 40 * 60:
            if self.conn is not None and not self.conn.closed:
                self.conn.close()
            self.conn, self.conn_at = self.conn_factory(), time.time()
        return self.conn

    def q(self, sql, params=None):
        with self.db().cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall() if cur.description else None

    def load_world(self, path: str = KAGGLE_CSV_PATH, max_rows: int | None = 50_000):
        data = load_kaggle_spark(self.spark, path=path, max_rows=max_rows)
        self._pool = data["transactions"].to_dict("records")
        mx = self.q("SELECT coalesce(max(substr(txn_id, 4)::bigint), 900000000) FROM transactions WHERE txn_id ~ '^SIM[0-9]+$'")[0][0]
        self._seq = itertools.count(int(mx) + 1)
        return self._pool

    def write_checkouts(self, rows: list[dict], force_abuse: bool = False):
        guard = self.use_guard and bool(self.q("SELECT to_regclass('risk.rules') IS NOT NULL")[0][0])
        now = dt.datetime.now(UTC)
        out, links, truth = [], [], []
        for r in rows:
            row = dict(r)
            row["txn_id"] = f"SIM{next(self._seq)}"
            row["txn_ts"] = now
            row["txn_hour"] = now.hour
            row["created_at"] = row["updated_at"] = now
            if force_abuse:
                row["promo_code"] = "REF500"
                row["address_mismatch"] = True
            if guard:
                decision, _, decision_id, _ = self.q(
                    "SELECT * FROM risk.authorize_checkout(%s::text, %s::text, %s::numeric, %s::text, %s::text, %s::boolean)",
                    (row["user_id"], row["zone_id"], row["amount"], row["promo_code"], row["device_id"], bool(row["address_mismatch"])),
                )[0]
                links.append((row["txn_id"], decision_id))
                if decision == "CAP_PROMO":
                    row["promo_discount"] = min(float(row["promo_discount"]), 50.0)
                elif decision == "DROP_FREE_DELIVERY":
                    row["delivery_waived"] = 0.0
                elif decision == "DECLINE":
                    row["status"] = "CANCELLED"
                self.stats[decision.lower()] = self.stats.get(decision.lower(), 0) + 1
            out.append(row)
            if force_abuse or int(row.get("is_fraudulent", 0)) == 1:
                truth.append((row["txn_id"], 1, "live_abuse_inject", "LIVE-ABUSE"))
        cols = [
            "txn_id", "txn_ts", "txn_hour", "user_id", "zone_id", "device_id", "ip_address",
            "payment_method", "product_category", "quantity", "amount", "promo_code",
            "promo_discount", "delivery_waived", "shipping_address", "billing_address",
            "address_mismatch", "status", "created_at", "updated_at",
        ]
        sql = f"INSERT INTO transactions ({', '.join(cols)}) VALUES ({', '.join(['%s'] * len(cols))}) ON CONFLICT DO NOTHING"
        with self.db().cursor() as cur:
            cur.executemany(sql, [tuple(_clean(x.get(c)) for c in cols) for x in out])
            if links:
                cur.executemany("UPDATE risk.promo_decisions SET txn_id = %s WHERE decision_id = %s", links)
            if truth:
                cur.executemany(
                    "INSERT INTO sim.fraud_truth (txn_id, is_fraudulent, pattern, incident_id) VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING",
                    truth,
                )
        self.stats["checkouts"] += len(out)
        self.stats["fraud_checkouts"] += len(truth)
        return [x["txn_id"] for x in out]

    def inject(self, user_id: str, zone_id: str = "Z0042", amount: float = 2200.0, with_complaint: bool = True, message: str | None = None):
        if self._pool is None:
            self.load_world()
        base = dict(self._pool[int(self.rng.integers(0, len(self._pool)))])
        base.update({"user_id": user_id, "zone_id": zone_id, "amount": float(amount), "promo_code": "REF500", "address_mismatch": True, "is_fraudulent": 1})
        ids = self.write_checkouts([base], force_abuse=True)
        if with_complaint:
            cid = f"C{int(time.time() * 1000) % 10_000_000:07d}"
            now = dt.datetime.now(UTC)
            msg = message or f"Promo REF500 capped on checkout {ids[0]} with mismatched billing/shipping address."
            with self.db().cursor() as cur:
                cur.execute(
                    "INSERT INTO complaints (complaint_id, txn_id, user_id, raised_at, channel, message) VALUES (%s, %s, %s, %s, %s, %s)",
                    (cid, ids[0], user_id, now, "app_chat", msg),
                )
            self.stats["complaints"] += 1
        return ids

    def stop(self):
        self._stop = True

    def run(self, minutes: int = 30):
        if self._pool is None:
            self.load_world()
        end = time.time() + minutes * 60
        self._stop, self.running = False, True
        while time.time() < end and not self._stop:
            tick = time.time()
            n = int(self.rng.poisson(self.tps))
            if n:
                idxs = self.rng.integers(0, len(self._pool), n)
                self.write_checkouts([self._pool[int(i)] for i in idxs])
            time.sleep(max(0.0, 1.0 - (time.time() - tick)))
        self.running = False
        return self.stats
