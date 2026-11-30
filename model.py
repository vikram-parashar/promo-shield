"""Training and scoring in plain pandas + scikit-learn, so it can be tested without Databricks."""
import numpy as np
import pandas as pd
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, precision_score, recall_score
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from features import MODEL_FEATURES

LABELS = {
    "account_age_mins": "account age", "device_accounts_7d": "accounts on device (7d)",
    "device_accounts_30d": "accounts on device (30d)", "device_used_signup_promo": "device reused signup promo",
    "subnet_accounts_24h": "accounts on network", "address_accounts_30d": "accounts at address",
    "promo_ratio_30d": "share of orders with promo", "promo_reject_ratio": "rejected promo retries",
    "cancel_rate_90d": "cancellation rate", "refund_rate_90d": "refund rate", "attempts_5m": "attempts in 5 min",
    "attempts_1h": "attempts in 1 hour", "attempts_24h": "attempts in 24 hours",
    "gap_free_delivery": "distance to free delivery", "margin_leakage_ratio": "subsidy vs margin",
}


def split_by_time(df):
    """Oldest 60% train, next 20% validation (picks the threshold), newest 20% test."""
    a, b = df.created_at.quantile([0.6, 0.8])
    return df[df.created_at < a], df[(df.created_at >= a) & (df.created_at < b)], df[df.created_at >= b]


def train(df, target_precision=0.7):
    """df: MODEL_FEATURES, created_at, user_id, label (what we observed), optional truth (simulator only)."""
    df = df.copy()
    df[MODEL_FEATURES] = df[MODEL_FEATURES].astype(float).fillna(0)
    tr, va, te = split_by_time(df)
    model = make_pipeline(StandardScaler(), LogisticRegression(class_weight="balanced", max_iter=2000))
    model.fit(tr[MODEL_FEATURES], tr.label)
    pv = model.predict_proba(va[MODEL_FEATURES])[:, 1]
    grid = np.arange(0.5, 0.995, 0.005)
    threshold = next((t for t in grid if precision_score(va.label, pv >= t, zero_division=0) >= target_precision),
                     float(np.quantile(pv, 0.98)))
    pt = model.predict_proba(te[MODEL_FEATURES])[:, 1]

    def scores(frame, p, column, prefix):
        if column not in frame or frame[column].sum() == 0:
            return {}
        return {f"{prefix}avg_precision": average_precision_score(frame[column], p),
                f"{prefix}precision": precision_score(frame[column], p >= threshold, zero_division=0),
                f"{prefix}recall": recall_score(frame[column], p >= threshold, zero_division=0)}

    unseen = ~te.user_id.isin(set(tr.user_id))
    metrics = {**scores(te, pt, "label", "test_"), **scores(te, pt, "truth", "truth_"),
               **scores(te[unseen], pt[unseen.to_numpy()], "label", "unseen_users_")}
    return model, float(threshold), {k: float(v) for k, v in metrics.items()}


def reasons(model, frame, top=3):
    """Template explanation: the features that pushed each score up the most."""
    x = frame[MODEL_FEATURES].astype(float).fillna(0)
    push = model[0].transform(x) * model[-1].coef_[0]
    out = []
    for i, row in enumerate(np.argsort(-push, axis=1)[:, :top]):
        parts = [f"{LABELS.get(MODEL_FEATURES[j], MODEL_FEATURES[j])} = {x.iat[i, j]:.3g}" for j in row if push[i, j] > 0]
        out.append(", ".join(parts))
    return out


def account_risk(scored, threshold, days=7):
    """scored: user_id, checkout_id, created_at, score, reason. One row per risky account."""
    recent = scored[scored.created_at >= scored.created_at.max() - pd.Timedelta(days=days)]
    hits = recent[recent.score >= threshold].sort_values("score", ascending=False)
    if hits.empty:
        return pd.DataFrame(columns=["user_id", "risk_score", "risk_level", "reason", "scored_at"])
    g = hits.groupby("user_id").agg(top=("score", "max"), n=("score", "size"), reason=("reason", "first")).reset_index()
    g["risk_score"] = (g.top * 100).round().astype(int)
    g["risk_level"] = np.where((g.n >= 2) & (g.top >= max(threshold, 0.9)), "high", "medium")
    g["scored_at"] = pd.Timestamp.now(tz="UTC")
    return g[["user_id", "risk_score", "risk_level", "reason", "scored_at"]]
