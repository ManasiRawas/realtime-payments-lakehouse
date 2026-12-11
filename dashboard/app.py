"""
PayStream operations dashboard. Reads Delta tables directly (delta-rs, no Spark needed):
  * snapshot mode (default, used on Streamlit Cloud): the gold snapshot that CI commits after each end-to-end run
  * live mode: set LAKE_URI (e.g. s3://lakehouse/lake) to read the gold tables while the stream is running
"""
from __future__ import annotations

import json
import os
from pathlib import Path

import duckdb
import pandas as pd
import plotly.express as px
import streamlit as st
from deltalake import DeltaTable

ROOT = Path(__file__).resolve().parents[1]
SNAPSHOT = ROOT / "snapshot"
LAKE_URI = os.getenv("LAKE_URI")

st.set_page_config(page_title="PayStream · real-time payments lakehouse", page_icon="⚡", layout="wide")


def _storage_options() -> dict | None:
    if not LAKE_URI or not LAKE_URI.startswith("s3://"):
        return None
    keys = ["AWS_ENDPOINT_URL", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_REGION", "AWS_ALLOW_HTTP"]
    return {k: os.environ[k] for k in keys if os.getenv(k)}


@st.cache_data(ttl=30)
def load(name: str) -> pd.DataFrame:
    if LAKE_URI:
        uri = f"{LAKE_URI}/gold/{name}"
    else:
        uri = str(SNAPSHOT / name)
    try:
        return DeltaTable(uri, storage_options=_storage_options()).to_pandas()
    except Exception:  # table not created yet
        return pd.DataFrame()


@st.cache_data(ttl=30)
def table_history(name: str) -> pd.DataFrame:
    try:
        return pd.DataFrame(DeltaTable(str(SNAPSHOT / name)).history())
    except Exception:
        return pd.DataFrame()


summary_path = SNAPSHOT / "run_summary.json"
summary = json.loads(summary_path.read_text()) if summary_path.exists() and not LAKE_URI else None

metrics = load("minute_metrics")
alerts = load("fraud_alerts")

st.title("⚡ PayStream — real-time payments & fraud lakehouse")
st.caption("Kafka → Spark Structured Streaming → Delta Lake (bronze · silver · gold) · stateful fraud rules · Terraform on AWS. "
           + ("**Live** from " + LAKE_URI if LAKE_URI else "Showing the gold snapshot from the latest CI end-to-end run."))

if metrics.empty:
    st.info("No gold data yet. Run the pipeline (see README) or wait for the CI run to publish a snapshot.")
    st.stop()

con = duckdb.connect()
con.register("m", metrics)
con.register("a", alerts)

tab_live, tab_fraud, tab_quality, tab_sql, tab_arch = st.tabs(
    ["Payments", "Fraud alerts", "Pipeline & data quality", "Query the lake", "How it works"])

with tab_live:
    k = con.sql("""select sum(transactions) tx, sum(volume_usd) vol, sum(approval_rate*transactions)/sum(transactions) ar,
                          sum(cross_border)::double/sum(transactions) xb, count(distinct window_start) mins from m""").df().iloc[0]
    c = st.columns(5)
    c[0].metric("Transactions", f"{int(k.tx):,}")
    c[1].metric("Volume (USD)", f"${k.vol:,.0f}")
    c[2].metric("Approval rate", f"{k.ar:.1%}")
    c[3].metric("Cross-border", f"{k.xb:.1%}")
    c[4].metric("Fraud alerts", f"{len(alerts):,}")

    countries = sorted(metrics["country"].unique())
    cats = sorted(metrics["category"].unique())
    f1, f2 = st.columns(2)
    sel_c = f1.multiselect("Country", countries, default=countries)
    sel_k = f2.multiselect("Category", cats, default=cats)
    mf = metrics[metrics.country.isin(sel_c) & metrics.category.isin(sel_k)]
    per_min = mf.groupby("window_start", as_index=False).agg(transactions=("transactions", "sum"), volume_usd=("volume_usd", "sum"))
    l, r = st.columns(2)
    l.plotly_chart(px.line(per_min, x="window_start", y="transactions", title="Transactions per minute (1-min tumbling windows)"),
                   width="stretch")
    r.plotly_chart(px.area(per_min, x="window_start", y="volume_usd", title="Payment volume per minute (USD)"),
                   width="stretch")
    by_cat = mf.groupby("category", as_index=False).agg(volume_usd=("volume_usd", "sum"), transactions=("transactions", "sum"))
    by_cat["avg_ticket"] = by_cat.volume_usd / by_cat.transactions
    l, r = st.columns(2)
    l.plotly_chart(px.bar(by_cat.sort_values("volume_usd"), x="volume_usd", y="category", orientation="h",
                          title="Volume by merchant category"), width="stretch")
    by_country = mf.groupby("country", as_index=False).agg(transactions=("transactions", "sum"))
    r.plotly_chart(px.bar(by_country.sort_values("transactions"), x="transactions", y="country", orientation="h",
                          title="Transactions by merchant country"), width="stretch")

with tab_fraud:
    if alerts.empty:
        st.info("No alerts yet.")
    else:
        rule_counts = alerts.groupby("rule").size().rename("alerts").reset_index()
        cols = st.columns(len(rule_counts))
        for col, row in zip(cols, rule_counts.itertuples()):
            col.metric(row.rule.replace("_", " ").title(), f"{row.alerts:,}")
        if summary:
            st.subheader("How good are the rules?")
            st.caption("Scored against the simulator's hidden ground-truth labels (never visible to the detection logic). "
                       "Precision = alerts that were real fraud. Recall = fraud cards that were caught.")
            st.dataframe(pd.DataFrame(summary["rules"]).rename(columns=str.title), hide_index=True, width="stretch")
        st.subheader("Rules")
        st.markdown(
            "- **Card testing** (stateful): ≥5 e-commerce charges under $5 on one card within 3 minutes — fraudsters checking stolen cards\n"
            "- **Impossible travel** (stateful): card-present payments in two countries within 30 minutes\n"
            "- **High-risk spend** (stateless): ≥7× the merchant's typical ticket at a high-risk merchant")
        f = st.multiselect("Rule", sorted(alerts.rule.unique()), default=sorted(alerts.rule.unique()))
        show = alerts[alerts.rule.isin(f)].sort_values("alert_ts", ascending=False)
        st.dataframe(show[["alert_ts", "rule", "card_id", "detail", "amount_usd", "event_ids"]], hide_index=True,
                     width="stretch", height=380)
        tl = alerts.assign(minute=pd.to_datetime(alerts.alert_ts).dt.floor("5min")).groupby(["minute", "rule"]).size().rename("alerts").reset_index()
        st.plotly_chart(px.bar(tl, x="minute", y="alerts", color="rule", title="Alerts per 5 minutes"), width="stretch")

with tab_quality:
    if summary:
        ch = summary["checks"]
        c = st.columns(4)
        c[0].metric("Messages ingested (bronze)", f"{ch['bronze_rows']:,}")
        c[1].metric("Quarantined (malformed)", f"{ch['quarantined']:,}")
        c[2].metric("Duplicates removed", f"{ch['bronze_rows'] - ch['silver_rows']:,}")
        c[3].metric("Failed DQ checks", f"{ch['dq_failed_rows']:,}")
        c = st.columns(4)
        c[0].metric("Silver rows", f"{ch['silver_rows']:,}")
        c[1].metric("Duplicates left in silver", ch["silver_duplicates"])
        c[2].metric("Merchant CDC merges", ch["merchant_merges"])
        c[3].metric("High-risk merchants v0 → now", f"{ch['high_risk_merchants_v0']} → {ch['high_risk_merchants_now']}",
                    help="Delta time travel: the merchant dimension at version 0 vs. after the CDC MERGEs")
        dq = load("dq_failures")
        if not dq.empty:
            st.plotly_chart(px.bar(dq.sort_values("count"), x="count", y="check", orientation="h",
                                   title="Rows failing each data-quality expectation (kept in silver, flagged is_valid = false)"),
                            width="stretch")
        st.caption("Assertions enforced in CI on every run: no duplicates in silver, malformed messages quarantined, "
                   "CDC MERGE executed, every rule fires with precision and recall ≥ 0.6.")
    else:
        st.info("Pipeline checks appear in snapshot mode (they come from the CI run summary).")

with tab_sql:
    st.caption("DuckDB over the gold Delta tables loaded in this app. Tables: `m` (minute_metrics), `a` (fraud_alerts).")
    q = st.text_area("SQL", "select category, sum(transactions) tx, round(sum(volume_usd)) volume_usd,\n"
                            "       round(sum(approval_rate*transactions)/sum(transactions), 4) approval_rate\n"
                            "from m group by 1 order by volume_usd desc", height=130)
    if st.button("Run", type="primary"):
        try:
            if not q.strip().lower().startswith(("select", "with")):
                raise ValueError("Only SELECT queries")
            st.dataframe(con.sql(q).df(), hide_index=True, width="stretch")
        except Exception as e:  # show the error, keep the app alive
            st.error(str(e))

with tab_arch:
    st.markdown("""
```
 producer (Python)            Kafka (KRaft)                 Spark Structured Streaming                     Delta Lake (S3 / MinIO)
 ─────────────────   ───►   payments            ───►  bronze: parse, Kafka metadata  ───►  bronze/payments  (+ bronze/quarantine)
 late · duplicate            merchant_updates    ───►  foreachBatch MERGE (CDC)      ───►  silver/merchants (SCD1, time travel)
 malformed · fraud                                      silver: watermark dedupe,     ───►  silver/payments  (partitioned by date)
                                                         DQ expectations, enrichment
                                                         gold: 1-min windows           ───►  gold/minute_metrics
                                                         applyInPandasWithState rules  ───►  gold/fraud_alerts
                                                                                              │
                                                     Glue crawlers → Athena  ◄────────────────┤   OPTIMIZE · Z-ORDER · VACUUM
                                                     this dashboard (delta-rs) ◄──────────────┘
```
**Design choices**
- **Exactly-once results on at-least-once delivery:** checkpoints + Delta transactional writes, plus `dropDuplicatesWithinWatermark(event_id)` so state stays bounded.
- **Late data:** a 30-minute watermark for de-duplication and a 10-minute watermark for windows; the travel rule also matches an earlier payment that arrives in a later micro-batch.
- **Bad data never stops the stream:** unparseable records go to a quarantine table; parseable-but-wrong records are kept in silver with `dq_failures` so nothing is silently dropped.
- **Every layer is its own query and checkpoint:** layers can be replayed independently; CI reruns the pipeline and asserts the rerun adds nothing.
- **Infra as code:** Terraform modules for S3 (versioned, KMS, lifecycle), Glue catalog + Delta crawlers, EMR Serverless with a least-privilege job role, optional MSK Serverless, and a budget alarm.
""")
    hist = table_history("minute_metrics")
    if not hist.empty:
        st.subheader("Delta transaction log (gold/minute_metrics snapshot)")
        st.dataframe(hist[[c for c in ["version", "timestamp", "operation", "operationMetrics"] if c in hist]],
                     hide_index=True, width="stretch")
