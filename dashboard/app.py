"""Live monitoring dashboard for the fraud model.

Reads what the trainer writes (models/metrics.jsonl, models/recent_scores.json)
and the live features in Feast. Refreshes itself every 5 seconds.

Usage (from dashboard/):  streamlit run app.py
"""
import json
import os
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from feast import FeatureStore

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "api"))
from model import DECISION_LOSS_USD, decide  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
METRICS_PATH = ROOT / "models" / "metrics.jsonl"
RECENT_PATH = ROOT / "models" / "recent_scores.json"
FEATURE_REPO = ROOT / "feature_repo"

# Fixed, colour-blind-safe series colours.
COLORS = {"AUC": "#257de0", "Precision": "#f47230", "Recall": "#00b894"}

st.set_page_config(page_title="fraudstream", page_icon="🛡️", layout="wide")
st.title("fraudstream · live fraud detection")
st.caption("Kafka → Flink SQL → Feast/Redis → online model (River). Refreshes every 5 s.")


@st.cache_resource
def get_store():
    os.environ.setdefault("REDIS_ADDR", "localhost:6379")
    return FeatureStore(repo_path=str(FEATURE_REPO))


def load_metrics() -> pd.DataFrame:
    if not METRICS_PATH.exists():
        return pd.DataFrame()
    rows = [json.loads(line) for line in METRICS_PATH.read_text().splitlines() if line.strip()]
    df = pd.DataFrame(rows)
    # Each trainer restart resets its counters; keep only the latest run.
    run_starts = df.index[df["labels"].diff().fillna(0) < 0]
    if len(run_starts):
        df = df.loc[run_starts[-1]:]
    df = df.reset_index(drop=True)
    df["time"] = df["ts"].map(datetime.fromtimestamp)
    # Fraud rate per 10 s interval, smoothed over 1 minute.
    d_fraud, d_labels = df["fraud_labels"].diff(), df["labels"].diff()
    df["fraud_rate"] = (d_fraud.rolling(6, min_periods=1).sum()
                        / d_labels.rolling(6, min_periods=1).sum()) * 100
    return df


def load_recent() -> pd.DataFrame:
    if not RECENT_PATH.exists():
        return pd.DataFrame()
    try:
        return pd.DataFrame(json.loads(RECENT_PATH.read_text()))
    except json.JSONDecodeError:
        return pd.DataFrame()


def line_chart(df, cols, title, y_title, y_range=None, colors=None):
    fig = go.Figure()
    for col in cols:
        fig.add_trace(go.Scatter(
            x=df["time"], y=df[col], name=col, mode="lines",
            line=dict(width=2, color=(colors or {}).get(col)),
            hovertemplate="%{y:.3f}<extra>" + col + "</extra>",
        ))
    fig.update_layout(
        title=dict(text=title, y=0.97, yanchor="top"), height=340,
        margin=dict(l=10, r=10, t=80, b=10),
        hovermode="x unified", yaxis_title=y_title,
        showlegend=len(cols) > 1,
        legend=dict(orientation="h", yanchor="bottom", y=1.0, x=0),
    )
    if y_range:
        fig.update_yaxes(range=y_range)
    return fig


@st.fragment(run_every="5s")
def live():
    m = load_metrics()
    recent = load_recent()

    if m.empty:
        st.info("No metrics yet. Start the trainer (python trainer.py) and wait ~1 minute.")
        return

    # ---- Freshness ----
    last = m.iloc[-1]
    age_s = datetime.now().timestamp() - last["ts"]
    if age_s > 60:
        st.warning(f"⏸️ No new metrics for {age_s / 60:.0f} min. Is the trainer running?")
    else:
        st.caption(f"🟢 Live · last update {age_s:.0f} s ago")

    # ---- KPI row: latest value, change vs ~5 minutes ago ----
    before = m.iloc[max(0, len(m) - 31)]
    k1, k2, k3, k4, k5 = st.columns(5)
    k1.metric("Labelled transactions", f"{int(last['labels']):,}",
              f"+{int(last['labels'] - before['labels']):,} in 5 min")
    k2.metric("Fraud rate (last min)", f"{last['fraud_rate']:.1f}%")
    k3.metric("Model AUC (rolling)", f"{last['rolling_auc']:.3f}",
              f"{last['rolling_auc'] - before['rolling_auc']:+.3f}")
    k4.metric("Precision", f"{last['precision']:.3f}",
              f"{last['precision'] - before['precision']:+.3f}")
    k5.metric("Recall", f"{last['recall']:.3f}",
              f"{last['recall'] - before['recall']:+.3f}")

    # ---- Charts ----
    c1, c2 = st.columns([3, 2])
    quality = m.rename(columns={"rolling_auc": "AUC", "precision": "Precision", "recall": "Recall"})
    c1.plotly_chart(
        line_chart(quality, ["AUC", "Precision", "Recall"], "Model quality as it learns",
                   "score (0–1)", [0, 1.02], COLORS),
        width="stretch", theme="streamlit",
    )
    c2.plotly_chart(
        line_chart(m, ["fraud_rate"], "Fraud rate, % of transactions", "%", None,
                   {"fraud_rate": COLORS["AUC"]}),
        width="stretch", theme="streamlit",
    )

    # ---- Recent decisions ----
    st.subheader("Last 500 scored transactions")
    if recent.empty:
        st.write("Waiting for scored transactions…")
    else:
        if "flagged" in recent:
            flagged = recent["flagged"].astype(bool)
        else:  # files written by an older trainer
            flagged = recent.apply(lambda r: decide(r["fraud_probability"], r["amount"]), axis=1)
        fraud = recent["actually_fraud"]
        s1, s2, s3, s4 = st.columns(4)
        s1.metric("✅ Fraud caught", int((flagged & fraud).sum()))
        s2.metric("❌ Fraud missed", int((~flagged & fraud).sum()))
        s3.metric("⚠️ False alarms", int((flagged & ~fraud).sum()))
        s4.metric("✔️ Correctly passed", int((~flagged & ~fraud).sum()))

        alerts = recent[flagged].iloc[::-1].head(15).copy()
        alerts["outcome"] = alerts["actually_fraud"].map({True: "✅ real fraud", False: "⚠️ false alarm"})
        st.markdown(f"**Latest alerts** (score × amount ≥ ${DECISION_LOSS_USD:.0f})")
        st.dataframe(
            alerts[["event_time", "user_id", "amount", "merchant_category", "country",
                    "fraud_probability", "outcome"]],
            hide_index=True, width="stretch",
            column_config={
                "event_time": "time (UTC)",
                "amount": st.column_config.NumberColumn("amount", format="$%.2f"),
                "fraud_probability": st.column_config.ProgressColumn(
                    "fraud score", min_value=0.0, max_value=1.0, format="%.2f"),
            },
        )

    # ---- Riskiest users, from the Feast online store ----
    st.subheader("Most active risky users right now (live from Feast)")
    feats = get_store().get_online_features(
        features=[
            "user_features_5m:txn_count_5m",
            "user_features_5m:amount_sum_5m",
            "user_features_5m:amount_max_5m",
            "user_features_5m:risky_category_count_5m",
        ],
        entity_rows=[{"user_id": u} for u in range(1, 501)],
    ).to_df().dropna()
    top = feats.sort_values(["risky_category_count_5m", "amount_max_5m"], ascending=False).head(10)
    st.dataframe(
        top, hide_index=True, width="stretch",
        column_config={
            "amount_sum_5m": st.column_config.NumberColumn("spent (5 min)", format="$%.0f"),
            "amount_max_5m": st.column_config.NumberColumn("largest (5 min)", format="$%.0f"),
            "txn_count_5m": "transactions (5 min)",
            "risky_category_count_5m": "risky-category txns (5 min)",
        },
    )


live()
