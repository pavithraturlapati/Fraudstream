# fraudstream

Real-time fraud detection for card transactions. Every transaction gets a fraud score in about 5 ms, based on what
that card holder has been doing over the last 5 minutes, and the model keeps learning as fraud reports come in.

Built with Kafka (Redpanda), Flink SQL, Feast, Redis, FastAPI, River, Streamlit and Docker.

[![ci](https://github.com/pavithraturlapati/Fraudstream/actions/workflows/ci.yml/badge.svg)](https://github.com/pavithraturlapati/Fraudstream/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

## Why I built this

Most fraud projects I came across were a notebook trained once on a Kaggle CSV. Real fraud detection doesn't work
like that. A $500 purchase is normal for one person and suspicious for another, so you need to know what that person
did a minute ago, not last night. Fraudsters also change tactics quickly, and you only find out a transaction was
fraud days later when the customer disputes it.

I wanted to build the whole thing end to end: live features, a model that learns from late labels, and a decision
that weighs what a missed fraud actually costs.

## What it does

- Scores each transaction in about 5 ms.
- Cuts expected fraud losses by around 92% compared with doing nothing, and costs 25% less than a typical
  hand-written fraud rule.
- Learns from every confirmed fraud case on its own. No retraining jobs, no restarts.

![Live dashboard showing model quality improving as it learns](docs/dashboard-1.png)

![Dashboard showing recent alerts and the riskiest users right now](docs/dashboard-2.png)

## How it works

```mermaid
flowchart LR
    P[Producer<br/>simulated card transactions] -->|transactions| K[(Kafka / Redpanda)]
    P -->|fraud labels, 30 s later| K
    K -->|transactions| F[Flink SQL<br/>5-min rolling features per user]
    F -->|user_features| K
    K -->|user_features| S[Push sink]
    S --> R[(Feast online store<br/>Redis)]
    R --> A[FastAPI /predict]
    K -->|transactions + features + labels| T[Online trainer<br/>River]
    T -->|model.pkl every 10 s, hot-reloaded| A
    T -->|metrics + recent scores| D[Streamlit dashboard]
    R --> D
```

A producer simulates 500 card holders making about 20 purchases a second. Some cards get stolen, some get tested with
tiny charges, and some honest customers travel or buy a new laptop, so fraud and normal spending overlap like they
do in real life. The fraud label for each purchase shows up 30 seconds later, standing in for a chargeback.

Flink reads every transaction and works out that user's last 5 minutes: how many purchases, how much spent, the
biggest one, and how many were in risky categories. Those features go into Feast, backed by Redis, and expire after
10 minutes so the API never scores with stale data.

When a request hits `/predict`, the API looks up the user's live features, combines them with the purchase, and
returns a fraud score and a decision. It flags a transaction when score × amount is at least $50, so a likely fraud
on a $3 charge doesn't use up a reviewer's time while a $1,400 one does.

The trainer waits for each label, scores the transaction first so the metrics stay honest, and then learns from it.
Every 10 seconds it saves a new model, and the API swaps it in on the next request.

## Results

Latency and the parity check come from the full pipeline running in Docker on my laptop; AUC and cost come from an
offline replay of the same simulator.

| What | Result | How |
|---|---|---|
| API latency (p50 / p95 / p99) | 5.1 / 6.6 / 7.4 ms | 300 requests from inside the API container (`api/bench.py`) |
| ROC AUC with vs without the streaming features | 0.977 vs 0.839 | Replay of the simulator, 3 seeds, 1 hour each |
| Expected cost per 1,000 transactions | $810, vs $1,082 for a rule and $9,674 for no checks | Same replay. A missed fraud costs its amount, each review costs $10 |
| Flink output vs my Python version of the features | 32 of 32 rows match | `experiments/flink_parity.py` against the running Flink job |

### Were the streaming features worth it?

That was the question I most wanted answered, because Flink and Feast add a lot of moving parts. So I replayed the
same simulated stream through three approaches and tuned each decision rule on the first half of the data, then
measured on the second half. Full output is in [docs/ablation.md](docs/ablation.md).

| Approach | ROC AUC | Flags when | Fraud $ caught | Cost per 1,000 txns |
|---|---|---|---|---|
| Hand-written rule | 0.804 | amount ≥ $200 in a risky category or country | 93% | $1,082 |
| Model, purchase details only | 0.839 | score × amount ≥ $30 | 91% | $1,486 |
| Model + streaming features, fixed threshold | 0.977 | score ≥ 0.15 | 92% | $1,390 |
| Model + streaming features (what's deployed) | 0.977 | score × amount ≥ $50 | 95% | $810 |

Two things surprised me. Without the 5-minute features, the model barely beat a simple rule. And even with a strong
model, a plain probability threshold cost more than the rule, because it kept flagging tiny card-testing charges.
Switching to score × amount fixed that.

The gap depends on my simulator, where a stolen card keeps committing fraud for a while; on less bursty data it would
be smaller.

## Design choices

| Choice | Reason |
|---|---|
| Flink `OVER` window, one row per transaction | The very next purchase already sees updated features |
| Feast push source | Feature definitions live in one place for both serving and training |
| Online learning with River | The model adapts within minutes and handles late labels naturally |
| One `build_features()` shared by the API and the trainer | Training and serving can't drift apart |
| Trainer snapshots features at purchase time, with the same delay and TTL as the API | It learns from what the API would have seen, up to sub-second timing differences |
| Kafka offsets committed only after the write succeeds | A crash replays data instead of losing it |

## Project layout

```
├── docker-compose.yml      # Kafka, Redis, Flink; --profile app adds the Python services
├── producer/               # simulated transactions and delayed fraud labels
├── flink/sql/features.sql  # 5-minute per-user features
├── feature_repo/           # Feast definitions and the Kafka → Feast sink
├── api/                    # scoring API, shared feature code, latency benchmark
├── trainer/                # online learning from the label stream
├── dashboard/              # Streamlit dashboard
├── experiments/            # feature ablation and Flink parity check
├── tests/                  # unit tests, run in CI with ruff
└── docs/                   # ablation results and screenshots
```

## License

MIT. See [LICENSE](LICENSE).
