"""Promo-Shield Ops (Databricks App, Streamlit). Reads and writes Lakebase directly."""
import pandas as pd
import streamlit as st

import config
import queries as Q
import simulator

st.set_page_config(page_title="Promo-Shield Ops", layout="wide")


def q(sql, params=None):
    """A fresh connection per call keeps tokens valid. Writes are never retried automatically."""
    with config.pg_connect() as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        if cur.description:
            return pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description])


def overview():
    st.header("Last hour")
    k = q(Q.OVERVIEW).iloc[0]
    for col, (label, value) in zip(st.columns(5), [
            ("Checkouts", f"{int(k.checkouts):,}"), ("Declined", int(k.declined)), ("Verification", int(k.step_up)),
            ("Subsidy withheld", f"₹{float(k.withheld):,.0f}"), ("Guard p95", f"{float(k.p95):.1f} ms")]):
        col.metric(label, value)
    st.subheader("Zones")
    st.dataframe(q(Q.ZONES), hide_index=True)


def review():
    st.header("Review queue")
    cases = q(Q.QUEUE)
    if cases.empty:
        st.success("Nothing waiting.")
    for r in cases.itertuples():
        with st.container(border=True):
            st.write(f"**{r.full_name}** ({r.user_id}) · ₹{float(r.cart_value):,.0f} · {r.promo_code or 'no code'} · {r.source}")
            st.text(r.reasons)
            a, b = st.columns(2)
            a.button("Genuine", key=f"g{r.checkout_id}", on_click=q, args=(Q.REVIEW, (r.checkout_id, "genuine")))
            b.button("Abuse", key=f"a{r.checkout_id}", type="primary", on_click=q, args=(Q.REVIEW, (r.checkout_id, "abuse")))


def accounts():
    st.header("Risky accounts")
    for r in q(Q.ACCOUNTS).itertuples():
        with st.container(border=True):
            st.write(f"**{r.full_name}** ({r.user_id}) · {r.risk_level} · {r.risk_score}/100")
            st.text(r.reason)
            a, b = st.columns(2)
            a.button("Block", key=f"b{r.user_id}", type="primary", on_click=q, args=(Q.BLOCK, (r.user_id, "Model + analyst")))
            b.button("Dismiss", key=f"d{r.user_id}", on_click=q, args=(Q.DISMISS, (r.user_id,)))
    st.subheader("Blocklist")
    for r in q(Q.BLOCKED).itertuples():
        a, b = st.columns([4, 1])
        a.write(f"{r.entity_type} {r.entity_id} · {r.reason}")
        b.button("Unblock", key=f"u{r.entity_type}{r.entity_id}", on_click=q, args=(Q.UNBLOCK, (r.entity_type, r.entity_id)))


def rules():
    st.header("Guard rules")
    with st.form("rules"):
        current = q(Q.RULES)
        new = {r.rule_key: st.number_input(r.description, min_value=0.0, value=float(r.value), key=r.rule_key)
               for r in current.itertuples()}
        if st.form_submit_button("Save"):
            for r in current.itertuples():
                if new[r.rule_key] != float(r.value):
                    q(Q.SAVE_RULE, (new[r.rule_key], r.rule_key))
            st.success("Saved. Applies to the next checkout.")


def demo():
    st.header("Demo")
    st.caption("Six accounts claim the welcome offer from one phone.")
    if st.button("Plant a referral ring"):
        stream = simulator.Streamer(config.pg_connect)
        with config.pg_connect() as conn:
            st.dataframe(pd.DataFrame(stream.referral_ring(conn)).astype(str), hide_index=True)


st.navigation([st.Page(overview, title="Overview"), st.Page(review, title="Review queue"),
               st.Page(accounts, title="Accounts"), st.Page(rules, title="Rules"),
               st.Page(demo, title="Demo")]).run()
