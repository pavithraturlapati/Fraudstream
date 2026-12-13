"""Do the streaming features earn their keep? Offline, reproducible comparison.

Replays the same synthetic stream the producer generates (same code, fixed seeds)
through three scorers, under the same conditions as the live system:

  rule        amount, scored only when the category is risky or the country is
              outside the core markets (a typical hand-written fraud rule)
  txn-only    the online model with request-time fields only
  streaming   the online model with request-time fields + the 5-minute
              per-user features that Flink computes and Feast serves

Live-system conditions reproduced:
  * features are computed per user over a 5-minute event-time window, including
    the current transaction (as the Flink OVER window does)
  * a feature row becomes visible to scoring FEATURE_LAG_S after its event time
    (Flink watermark + push-sink batch), and expires after FEATURE_TTL_S (Feast ttl)
  * labels arrive LABEL_DELAY_S after the transaction; the model only learns then
  * every transaction is scored before the model has learned from it

Two decision rules are compared for each model, both tuned on the first half of
the post-warm-up stream by minimising expected cost and evaluated on the second half:
  fixed threshold   flag when p >= t
  expected loss     flag when p x amount >= k  (amount-aware; what the API uses)

Usage (from the repo root):  python experiments/feature_ablation.py
Writes docs/ablation.md.
"""
import random
import statistics
import sys
from collections import defaultdict, deque
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "api"))
sys.path.insert(0, str(ROOT / "producer"))
from model import (  # noqa: E402
    RISKY_CATEGORIES,
    build_features,
    features_as_of,
    new_model,
)

import producer as sim  # noqa: E402

SEEDS = [1, 2, 3]
RATE = 20                    # transactions per second (producer default)
DURATION_S = 3600            # one hour of stream per seed
WARMUP_S = 600               # first 10 minutes excluded from evaluation
WINDOW_S = 300               # Flink window
FEATURE_LAG_S = 6            # watermark (5 s) + push-sink batch (1 s)
LABEL_DELAY_S = sim.LABEL_DELAY_S
FRAUD_WEIGHT = 10.0
REVIEW_COST_USD = 10.0       # assumed cost of reviewing one flagged transaction
THRESHOLDS = np.round(np.arange(0.05, 1.0, 0.05), 2)
LOSS_GRID = np.array([1, 2, 5, 10, 20, 30, 50, 75, 100, 150, 200, 300, 500], float)


def auc(scores, labels):
    """ROC AUC via the rank-sum (Mann-Whitney) formulation, ties averaged."""
    scores, labels = np.asarray(scores, float), np.asarray(labels, bool)
    order = scores.argsort(kind="mergesort")
    ranks = np.empty(len(scores))
    sorted_scores = scores[order]
    i = 0
    while i < len(scores):
        j = i
        while j + 1 < len(scores) and sorted_scores[j + 1] == sorted_scores[i]:
            j += 1
        ranks[order[i:j + 1]] = (i + j) / 2 + 1
        i = j + 1
    n_pos, n_neg = labels.sum(), (~labels).sum()
    return (ranks[labels].sum() - n_pos * (n_pos + 1) / 2) / (n_pos * n_neg)


def cost(flagged, labels, amounts):
    """Missed fraud costs its amount; every flag costs one review."""
    missed = (~flagged & labels)
    return amounts[missed].sum() + REVIEW_COST_USD * flagged.sum()


def outcomes(flagged, labels):
    tp = int((flagged & labels).sum())
    fp = int((flagged & ~labels).sum())
    fn = int((~flagged & labels).sum())
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    return precision, recall


def replay(seed):
    """Return per-transaction (time, amount, label, score per scorer)."""
    random.seed(seed)
    users = sim.make_users()
    t0 = datetime(2026, 1, 1)
    history = defaultdict(deque)          # user -> (t, amount, category) in window
    feature_rows = defaultdict(deque)     # user -> (visible_at, row)
    models = {"txn-only": new_model(), "streaming": new_model()}
    pending = deque()                     # (learn_at, {name: x}, y)
    rows = []

    n = DURATION_S * RATE
    for i in range(n):
        t = i / RATE
        txn, label = sim.make_txn(users)
        txn["event_time"] = (t0 + timedelta(seconds=t)).isoformat(sep=" ", timespec="milliseconds")
        u, y = txn["user_id"], bool(label["is_fraud"])

        # labels that have arrived by now -> learn
        while pending and pending[0][0] <= t:
            _, xs, yy = pending.popleft()
            for name, m in models.items():
                m.learn_one(xs[name], yy, w=FRAUD_WEIGHT if yy else 1.0)

        # what the online store holds for this user right now
        q = feature_rows[u]
        visible = None
        while q and q[0][0] <= t:
            visible = q.popleft()[1]
        if visible is not None:
            q.appendleft((t - 1e-9, visible))  # keep the newest visible row
        snap = features_as_of(visible, txn["event_time"])

        xs = {
            "txn-only": build_features(txn, snap, include_streaming=False),
            "streaming": build_features(txn, snap, include_streaming=True),
        }
        scores = {name: m.predict_proba_one(xs[name]).get(True, 0.0) for name, m in models.items()}
        suspicious = txn["merchant_category"] in RISKY_CATEGORIES or xs["txn-only"]["is_outside_core_markets"]
        scores["rule"] = txn["amount"] if suspicious else 0.0
        rows.append((t, txn["amount"], y, scores))
        pending.append((t + LABEL_DELAY_S, xs, y))

        # Flink: update this user's window (current row included) and emit a feature row
        h = history[u]
        h.append((t, txn["amount"], txn["merchant_category"]))
        while h and h[0][0] < t - WINDOW_S:
            h.popleft()
        amounts = [a for _, a, _ in h]
        row = {
            "event_time": txn["event_time"],
            "txn_count_5m": len(h),
            "amount_sum_5m": sum(amounts),
            "amount_avg_5m": sum(amounts) / len(amounts),
            "amount_max_5m": max(amounts),
            "risky_category_count_5m": sum(c in RISKY_CATEGORIES for *_, c in h),
        }
        feature_rows[u].append((t + FEATURE_LAG_S, row))
    return rows


def evaluate(rows):
    rows = [r for r in rows if r[0] >= WARMUP_S]
    half = len(rows) // 2
    calib, test = rows[:half], rows[half:]

    def arrays(part, name):
        return (np.array([r[3][name] for r in part]), np.array([r[2] for r in part]),
                np.array([r[1] for r in part]))

    # (row key, scorer, decision rule, grid)
    variants = [
        ("rule", "rule", "threshold", np.array([0, 50, 100, 150, 200, 300, 400, 500, 750, 1000], float)),
        ("txn-only/threshold", "txn-only", "threshold", THRESHOLDS),
        ("txn-only/loss", "txn-only", "loss", LOSS_GRID),
        ("streaming/threshold", "streaming", "threshold", THRESHOLDS),
        ("streaming/loss", "streaming", "loss", LOSS_GRID),
    ]
    out = {}
    for key, name, rule, grid in variants:
        s_c, y_c, a_c = arrays(calib, name)
        s_t, y_t, a_t = arrays(test, name)

        def flags(s, a, v, rule=rule):
            if rule == "loss":
                return s * a >= v
            return s >= v if v > 0 else s > 0

        best = min(grid, key=lambda v: cost(flags(s_c, a_c, v), y_c, a_c))
        f = flags(s_t, a_t, best)
        p, r = outcomes(f, y_t)
        out[key] = {
            "auc": auc(s_t, y_t),
            "param": float(best),
            "precision": p,
            "recall": r,
            "dollar_recall": a_t[f & y_t].sum() / a_t[y_t].sum(),
            "cost_per_1k": cost(f, y_t, a_t) / len(y_t) * 1000,
            "fraud_loss_per_1k": a_t[y_t].sum() / len(y_t) * 1000,
        }
    return out


def fmt(values, money=False, digits=2):
    m, s = statistics.mean(values), statistics.pstdev(values)
    if money:
        return f"${m:,.0f} ± {s:,.0f}"
    return f"{m:.{digits}f} ± {s:.{digits}f}"


def main():
    results = []
    for seed in SEEDS:
        print(f"seed {seed}: replaying {DURATION_S * RATE:,} transactions ...", flush=True)
        r = evaluate(replay(seed))
        results.append(r)
        for key, v in r.items():
            print(f"  {key:20s} AUC {v['auc']:.3f}  param {v['param']:g}  precision {v['precision']:.2f}  "
                  f"recall {v['recall']:.2f}  $-recall {v['dollar_recall']:.2f}  cost/1k ${v['cost_per_1k']:,.0f}")

    rows = [
        ("rule", "Rule: amount, if risky category or outside core markets", "flag amount ≥ ${:,.0f}"),
        ("txn-only/threshold", "Model, transaction fields only", "p ≥ {:.2f}"),
        ("txn-only/loss", "Model, transaction fields only", "p × amount ≥ ${:,.0f}"),
        ("streaming/threshold", "Model + streaming features", "p ≥ {:.2f}"),
        ("streaming/loss", "**Model + streaming features (deployed)**", "**p × amount ≥ ${:,.0f}**"),
    ]
    get = lambda k, f: [r[k][f] for r in results]  # noqa: E731
    no_flags = statistics.mean(r["rule"]["fraud_loss_per_1k"] for r in results)

    lines = [
        "# Feature ablation and decision rule",
        "",
        f"Generated by `experiments/feature_ablation.py`: {len(SEEDS)} seeds, {DURATION_S // 60} min of stream each at "
        f"{RATE} transactions/s, first {WARMUP_S // 60} min excluded. Each decision rule is tuned on the first half of "
        f"the evaluated stream by minimising expected cost (missed fraud = its amount, each flag = "
        f"${REVIEW_COST_USD:.0f} review) and measured on the second half. Values are mean ± std across seeds. "
        "ROC AUC depends only on the scorer, not the decision rule.",
        "",
        "| Scorer | ROC AUC | Decision (median of tuned values) | Precision | Recall (count) "
        "| Fraud $ caught | Expected cost per 1,000 txns |",
        "| --- | --- | --- | --- | --- | --- | --- |",
    ]
    for key, label, decision in rows:
        lines.append(
            f"| {label} | {fmt(get(key, 'auc'), digits=3)} | {decision.format(statistics.median(get(key, 'param')))} | "
            f"{fmt(get(key, 'precision'))} | {fmt(get(key, 'recall'))} | {fmt(get(key, 'dollar_recall'))} | "
            f"{fmt(get(key, 'cost_per_1k'), money=True)} |")
    lines += ["", f"Flagging nothing costs **${no_flags:,.0f}** per 1,000 transactions in fraud losses.", ""]

    out = ROOT / "docs" / "ablation.md"
    out.parent.mkdir(exist_ok=True)
    out.write_text("\n".join(lines), encoding="utf-8")
    print(f"\nwrote {out}")
    print("\n".join(lines))


if __name__ == "__main__":
    main()
