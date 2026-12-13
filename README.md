# fraudstream: real-time fraud detection with streaming features and continuous learning

A complete, runnable fraud detection system that scores every card transaction in **~7 ms** using features
computed **live** from each user's last 5 minutes of activity, and a model that **retrains itself every time a
fraud label arrives**.

Built with **Kafka (Redpanda) · Flink SQL · Feast · Redis · FastAPI · River · Streamlit · Docker**.

[![ci](https://github.com/pavithraturlapati/Fraudstream/actions/workflows/ci.yml/badge.svg)](https://github.com/pavithraturlapati/Fraudstream/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

![Live dashboard: KPI tiles and charts of model AUC, precision and recall improving as the model learns](docs/dashboard-1.png)

![Dashboard: outcomes of the last 500 scored transactions, latest alerts marked real fraud or false alarm, and the most active risky users from Feast](docs/dashboard-2.png)

*The live Streamlit dashboard, running fully in Docker (`docker compose --profile app up`) with a fresh model after ~30 minutes of online learning. Top: KPI tiles, model quality as it learns, fraud rate over time. Bottom: caught / missed / false alarms for the last 500 transactions, the latest alerts with their fraud scores, and the riskiest users read live from Feast.*

| Result | Value |
|---|---|
| Prediction latency (feature lookup + model), p50 / p95 / p99 | **7.0 / 11.8 / 13.6 ms** |
| Model rolling ROC AUC after ~1 hour of live online learning (68,883 labels) | **0.97** |
| ROC AUC with vs without the streaming features (offline replay, 3 seeds) | **0.977 vs 0.839** |
| Expected cost per 1,000 transactions vs a hand-written rule | **$810 vs $1,082** ([details](#do-the-streaming-features-help)) |
| Stream rate | ~20 transactions/s + 20 labels/s, sustained |
| Fraud rate in the stream | ~2% |

---

## Contents

1. [The problem](#the-problem)
2. [How one transaction flows through the system](#how-one-transaction-flows-through-the-system)
3. [Architecture](#architecture)
4. [Components in detail](#components-in-detail)
5. [Results and how they were measured](#results-and-how-they-were-measured), including the [feature ablation](#do-the-streaming-features-help)
6. [Run it yourself](#run-it-yourself)
7. [Configuration](#configuration)
8. [Design decisions and trade-offs](#design-decisions-and-trade-offs)
9. [Limitations](#limitations)
10. [Project structure](#project-structure)
11. [Troubleshooting](#troubleshooting)
12. [Tests and CI](#tests-and-ci)
13. [License](#license)

---

## The problem

Fraud detection has to answer in milliseconds, while the customer is still at the checkout, and it has to judge
each transaction **against that customer's own recent behaviour**: $500 is normal for one person and alarming for
another. Two things make this hard:

- **Features must be fresh.** "How much has this card spent in the last 5 minutes?" is useless if it was computed
  in last night's batch job. It has to be updated as each transaction happens.
- **Fraud patterns change.** Fraudsters adapt within days. A model retrained once a month falls behind, so the model
  should learn from every confirmed fraud case as soon as the bank knows about it.
- **The truth arrives late.** The bank only learns a transaction was fraud when the customer disputes it. This system
  simulates that **label delay** (30 seconds here, days in real life) and trains correctly despite it.

---

## How one transaction flows through the system

| Time | What happens | Component |
|---|---|---|
| t = 0 | User 233 spends $1,450 on electronics in Nigeria. The event is written to Kafka topic `transactions`, keyed by `user_id` | `producer/` |
| t ≈ 0–5 s | Flink adds it to user 233's 5-minute window and emits updated features (count, sum, average, max, risky-category count) to topic `user_features` | `flink/` |
| t ≈ 1 s later | The push sink writes user 233's newest feature row into Redis through Feast | `feature_repo/push_sink.py` |
| on request | `POST /predict` fetches user 233's live features from Redis (~3 ms), combines them with the transaction, the model returns a fraud score (~0.5 ms), and the transaction is flagged if score × amount ≥ $50 | `api/` |
| t = 30 s | The label ("was it fraud?") arrives on topic `labels`. The trainer scores the transaction with the current model (to measure accuracy honestly), then learns from it | `trainer/` |
| every 10 s | The trainer saves a new `model.pkl`. The API notices the file changed and loads it on its next request, with no restart | `trainer/`, `api/` |
| every 5 s | The dashboard refreshes with new metrics, alerts and the riskiest users | `dashboard/` |

---

## Architecture

```mermaid
flowchart LR
    P[Producer<br/>fake card transactions] -->|transactions| K[(Kafka / Redpanda)]
    P -->|labels, 30 s later| K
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

Everything runs in Docker Compose: `docker compose --profile app up` starts the infrastructure and the five Python
services. For development, the Python services can instead run on the host against the same containers.

---

## Components in detail

### 1. Producer: a simulated card network (`producer/producer.py`)

Generates ~20 transactions per second for 500 card holders and sends a fraud label for each one 30 seconds later.

| Behaviour | How it is simulated |
|---|---|
| Normal spending | Each user has a typical amount ($10–120) and a home country (US, CA, GB, DE) |
| Legitimate big purchases | 3% of normal transactions are $150–1,500 in electronics, travel or online |
| Travel | 5% of normal transactions happen abroad |
| Cards being stolen and blocked | Users become compromised at a low rate and recover quickly, keeping ~2–3% compromised at any time |
| Card testing | 30% of fraud is small online charges ($1–20) to check a stolen card works |
| Large fraud | 70% of fraud is $80–1,500, mostly in online, electronics or travel, half from abroad |

The overlap between fraud and normal behaviour is deliberate: with clean separation the model scores a perfect
AUC, which is unrealistic.

Every message gets a **delivery callback**, so the producer reports how many messages Kafka actually confirmed
(`confirmed by Kafka: N ok, 0 failed`) rather than how many it merely buffered.

**Kafka topics**

| Topic | Key | Partitions | Example value |
|---|---|---|---|
| `transactions` | `user_id` | 3 | `{"txn_id": "68ea…", "user_id": 287, "amount": 136.91, "merchant_category": "fuel", "country": "US", "event_time": "2026-12-02 18:13:38.272"}` |
| `labels` | `user_id` | 3 | `{"txn_id": "68ea…", "user_id": 287, "is_fraud": 0}` |
| `user_features` | `user_id` | 3 | see Flink below |

Keying by `user_id` keeps each user's events in order within a partition, which the windowed features depend on.
Timestamps are UTC.

### 2. Flink SQL: streaming features (`flink/sql/features.sql`)

A Flink 1.20 job (one JobManager, one TaskManager with 2 slots) reads `transactions` as a table and, **for every
transaction**, computes the user's behaviour over the preceding 5 minutes:

```sql
INSERT INTO user_features
SELECT user_id, txn_id, event_time, amount,
       COUNT(*)    OVER w AS txn_count_5m,
       SUM(amount) OVER w AS amount_sum_5m,
       AVG(amount) OVER w AS amount_avg_5m,
       MAX(amount) OVER w AS amount_max_5m,
       SUM(CASE WHEN merchant_category IN ('online','electronics','travel') THEN 1 ELSE 0 END)
                   OVER w AS risky_category_count_5m
FROM transactions
WINDOW w AS (PARTITION BY user_id ORDER BY event_time
             RANGE BETWEEN INTERVAL '5' MINUTE PRECEDING AND CURRENT ROW);
```

- **Event time, not arrival time:** windows use the timestamp inside each event, so replaying a backlog produces
  the same features as live processing.
- **Watermark:** events up to 5 seconds out of order are still counted; later ones are dropped.
- **Idle partitions:** `table.exec.source.idle-timeout = 10 s` stops a quiet partition from stalling event time.

Output example (one row per transaction):

```json
{"user_id": 233, "txn_id": "2bb7…", "event_time": "2026-12-02 18:34:24.73", "amount": 35.53,
 "txn_count_5m": 3, "amount_sum_5m": 94.93, "amount_avg_5m": 31.64, "amount_max_5m": 35.53,
 "risky_category_count_5m": 1}
```

### 3. Feast + Redis: the online feature store (`feature_repo/`)

| File | Role |
|---|---|
| `feature_store.yaml` | Project `fraudstream`; Redis as the online store; local file registry and offline store |
| `features.py` | Entity `user` (join key `user_id`), a `PushSource`, and FeatureView `user_features_5m` with the 5 features and a **10-minute TTL** |
| `push_sink.py` | Consumes `user_features`, keeps the newest row per user, pushes to Feast once per second |
| `read_features.py` | Command-line lookup, the same call the API makes |

- **Features as code:** `feast apply` registers the definitions and prepares Redis.
- **TTL:** a feature older than 10 minutes is served as empty instead of stale.
- **At-least-once ingestion:** the sink commits its Kafka offset only **after** Feast confirms the write. During
  development the sink crashed on an unexpected timestamp format; on restart it replayed the uncommitted batch and
  no features were lost.

### 4. Prediction API (`api/app.py`, `api/model.py`)

`POST /predict` with a transaction returns a fraud score, the expected loss, a decision, the features used and a
latency breakdown.

Request:

```json
{"user_id": 233, "amount": 1450, "merchant_category": "electronics", "country": "NG"}
```

Example response (values vary with the model's training history):

```json
{
  "user_id": 233,
  "fraud_probability": 0.7356,
  "expected_loss_usd": 1066.62,
  "is_fraud": true,
  "decision_rule": "fraud_probability x amount >= $50",
  "model_trained": true,
  "features": {
    "log_amount": 7.28, "is_risky_category": 1.0, "is_outside_core_markets": 1.0,
    "txn_count_5m": 7.0, "log_amount_sum_5m": 7.08, "log_amount_max_5m": 6.90,
    "risky_category_count_5m": 5.0, "amount_vs_avg_5m": 8.48
  },
  "latency_ms": {"feature_lookup": 22.19, "model": 0.1, "total": 22.29}
}
```

The same user buying $12 of groceries in the US scores near zero (0.005, expected loss $0.06) and is not flagged.
Single requests after the API has been idle include connection warm-up; warm requests take ~7 ms (see Results).

**Model input features** (built by one shared function, `build_features()`, used by both the API and the trainer):

| Feature | Source | Meaning |
|---|---|---|
| `log_amount` | request | Size of this purchase (log-scaled) |
| `is_risky_category` | request | Online, electronics or travel |
| `is_outside_core_markets` | request | Country outside a fixed set of core markets (US, CA, GB, DE); a global flag, not a per-user home-country check |
| `txn_count_5m` | Feast | Transactions in the last 5 minutes |
| `log_amount_sum_5m` | Feast | Spending in the last 5 minutes |
| `log_amount_max_5m` | Feast | Largest purchase in the last 5 minutes |
| `risky_category_count_5m` | Feast | Risky-category purchases in the last 5 minutes |
| `amount_vs_avg_5m` | both | This amount relative to the user's recent average |

Details: the feature store and model load once at startup; each request checks the model file's timestamp and
hot-reloads a new version; Pydantic rejects malformed requests; `model_trained` reflects whether the loaded model
has learned from any example (an untrained model scores everything 0.5), and only then is a decision returned.

### 5. Online trainer (`trainer/trainer.py`)

Consumes all three topics and learns from every label as it arrives.

1. **On a transaction:** store it with a snapshot of the features the online store would serve at that moment:
   the newest Flink row that is at least 1 s old (the push sink's batch interval) and younger than the 10-minute
   Feast ttl. This mirrors serving closely; the remaining difference is sub-second timing of individual pushes.
2. **On its label (30 s later):** look up the stored transaction and snapshot, build features, score them with the
   current model, update the metrics, then call `learn_one`.
3. **Every 10 s:** save `models/model.pkl` (atomic write), append metrics to `models/metrics.jsonl`, and write the
   last 500 scored transactions for the dashboard.

| Choice | Why |
|---|---|
| River `StandardScaler` + `LogisticRegression` (SGD, lr 0.05) | Learns one example at a time; tiny and fast to serve |
| Point-in-time feature snapshots | Training on features from after the transaction would leak future information |
| Progressive validation (score before learn) | Every metric is measured on data the model has not trained on |
| Fraud examples weighted ×10 | Fraud is ~2% of data; weighting raises recall at the cost of precision |
| Same decision rule as the API (`decide()`) | Precision and recall on the dashboard describe the decisions actually made |
| Rolling AUC over the last 2,000 labels | Shows current quality rather than an all-time average |

### 6. Dashboard (`dashboard/app.py`)

A Streamlit page that refreshes every 5 seconds:

- a freshness indicator that warns when the trainer has stopped writing metrics
- KPI tiles: labelled transactions, fraud rate, rolling AUC, precision and recall, each with its 5-minute change
- charts of model quality as it learns and of the fraud rate over time
- outcomes for the last 500 transactions: fraud caught, fraud missed, false alarms, correctly passed
- the latest alerts, each marked as real fraud or a false alarm
- the most active risky users right now, read live from Feast

Screenshots of both halves are at the [top of this README](#fraudstream-real-time-fraud-detection-with-streaming-features-and-continuous-learning).

---

## Results and how they were measured

All numbers come from one laptop (Windows, Docker Desktop with WSL 2) running the full pipeline.

| Metric | Value | Method |
|---|---|---|
| API latency p50 / p95 / p99 | 7.0 / 11.8 / 13.6 ms | `api/bench.py`: 300 sequential requests over one HTTP connection, random users and amounts |
| Mean latency | 14.4 ms | Higher than p99 because a few requests (connection warm-up) were very slow; this is why percentiles are reported |
| Rolling ROC AUC | 0.97 | Progressive validation over the last 2,000 labels, after 68,883 labels (~1 hour) |
| Recall / precision (live) | 0.80 / 0.29 | Cumulative since the trainer started, using the earlier fixed 0.5 threshold |

### Do the streaming features help?

The live metrics come from data the project's own generator produces, so they cannot show on their own that the
Flink/Feast features are worth the infrastructure. `experiments/feature_ablation.py` answers that offline: it replays
the same simulator (fixed seeds) through three scorers under live-system conditions (5-minute event-time windows,
6 s feature visibility lag, 10-minute ttl, 30 s label delay, score-before-learn), tunes each decision rule on the first
half of the stream by minimising expected cost, and reports the second half. Full output: [docs/ablation.md](docs/ablation.md).

| Scorer | ROC AUC | Decision (median of tuned values) | Precision | Recall (count) | Fraud $ caught | Expected cost per 1,000 txns |
| --- | --- | --- | --- | --- | --- | --- |
| Rule: amount, if risky category or outside core markets | 0.804 ± 0.011 | flag amount ≥ $200 | 0.25 ± 0.04 | 0.60 ± 0.02 | 0.93 ± 0.01 | $1,082 ± 220 |
| Model, transaction fields only | 0.839 ± 0.015 | p ≥ 0.25 | 0.13 ± 0.03 | 0.63 ± 0.01 | 0.78 ± 0.01 | $2,970 ± 438 |
| Model, transaction fields only | 0.839 ± 0.015 | p × amount ≥ $30 | 0.16 ± 0.04 | 0.61 ± 0.03 | 0.91 ± 0.01 | $1,486 ± 129 |
| Model + streaming features | 0.977 ± 0.001 | p ≥ 0.15 | 0.22 ± 0.01 | 0.90 ± 0.03 | 0.92 ± 0.03 | $1,390 ± 33 |
| **Model + streaming features (deployed)** | 0.977 ± 0.001 | **p × amount ≥ $50** | 0.31 ± 0.01 | 0.65 ± 0.02 | 0.95 ± 0.01 | $810 ± 67 |

What this shows:

- **The streaming features carry the signal.** The same online model goes from 0.839 to 0.977 ROC AUC when the
  5-minute per-user features are added. Transaction fields alone barely beat a hand-written rule (0.804).
- **A good score is not enough; the decision rule matters.** With a fixed probability threshold, even the streaming
  model costs more than the simple rule ($1,390 vs $1,082 per 1,000 transactions) because it spends reviews on
  small card-testing charges. Flagging on expected loss (score × amount) fixes that: $810, the lowest of all, while
  catching 95% of fraud dollars. Count-based recall drops to 0.65 because small frauds are deliberately let through.

### Choosing the decision rule

The API flags a transaction when **fraud score × amount ≥ $50** (`DECISION_LOSS_USD` in `api/model.py`). The cost
model behind it: a missed fraud costs the transaction amount, and every flag costs a $10 review. The $50 cut-off is
higher than $10 because the score is not a calibrated probability: fraud is up-weighted ×10 in training, which
inflates scores. The value was tuned on held-out data in the ablation and should be re-tuned if the review cost or
the class weight changes.

---

## Run it yourself

### Option A: everything in Docker (any OS, one command)

Requires Docker Desktop (or Docker Engine with Compose v2) and ~6 GB free RAM.

```bash
git clone https://github.com/pavithraturlapati/Fraudstream.git
cd Fraudstream
docker compose --profile app up -d --build
```

The first build takes a few minutes (Flink and Python images). Compose then starts, in order: Redpanda, the topic
setup, Redis, Feast registration, the Flink cluster (which submits the feature job itself), and the five Python
services: producer, Feast sink, API, trainer and dashboard. Open http://localhost:8501 and give the trainer 1–2
minutes before the first metrics appear; quality keeps improving for about 30–60 minutes.

Logs for one service: `docker compose logs -f trainer`. Stop: `docker compose --profile app stop`.
Remove everything, including the Feast registry volume: `docker compose --profile app down -v`.

### Option B: Python services on the host (for development)

Infrastructure runs in Docker, and the Python services run in a local Python 3.11 environment so code changes take
effect on restart without rebuilding images.

**First-time setup (Windows PowerShell):**

```powershell
git clone https://github.com/pavithraturlapati/Fraudstream.git
cd Fraudstream

# Python 3.11 environment (uv downloads Python 3.11 if you don't have it)
python -m pip install uv
python -m uv venv $HOME\venvs\fraud311 --python 3.11
& $HOME\venvs\fraud311\Scripts\Activate.ps1
python -m ensurepip --upgrade
python -m pip install -r requirements.txt

# Infrastructure: Redpanda, topics, Redis, Flink (the feature job is submitted automatically)
docker compose up -d --build

# Register the features with Feast (needs Redis running)
cd feature_repo
python make_seed.py
feast apply
cd ..
```

**Start (Windows):** `.\start.ps1` starts the containers, waits until the Flink feature job is running, and opens
five terminal tabs: producer, Feast sink, API, trainer and dashboard.

**Start manually (any OS)**, after `docker compose up -d`, one terminal each:

| Folder | Command |
|---|---|
| repo root | `python producer/producer.py` |
| `feature_repo` | `python push_sink.py` |
| `api` | `uvicorn app:app --port 8000` |
| `trainer` | `python trainer.py` |
| `dashboard` | `streamlit run app.py` |

On macOS/Linux, activate the environment with `source ~/venvs/fraud311/bin/activate`.

**Stop:** Ctrl+C in each service terminal, then `docker compose stop`.

### Check it is working

| URL | What you should see |
|---|---|
| http://localhost:8501 | Dashboard with "Live" and rising AUC |
| http://localhost:8000/docs | API docs; POST /predict → Try it out → Execute |
| http://localhost:8081 | Flink job `user-features-5m` in RUNNING state |
| http://localhost:8080 | Kafka topics with messages arriving |

Measure latency from the host: `python api/bench.py` (set `API_URL` to target another address).

The trained model and metrics persist in `models/`. Flink keeps no checkpoints, so the feature job restarts from the
latest Kafka offset whenever the JobManager restarts; the JobManager resubmits it automatically.

---

## Configuration

| Setting | Where | Default | Effect |
|---|---|---|---|
| `--rate` | `producer.py` argument | 20 /s | Transactions per second |
| `LABEL_DELAY_S` | `producer.py` | 30 s | How late fraud labels arrive |
| `N_USERS` | `producer.py` | 500 | Number of simulated card holders |
| Window length | `flink/sql/features.sql` | 5 minutes | Look-back for every feature |
| Watermark | `flink/sql/features.sql` | 5 s | Tolerance for out-of-order events |
| `ttl` | `feature_repo/features.py` | 10 minutes | Age after which features are served empty |
| `BATCH_SECONDS` | `push_sink.py` | 1 s | How often features are pushed to Redis |
| `FRAUD_WEIGHT` | `trainer.py` | 10 | Weight of each fraud example in training |
| `DECISION_LOSS_USD` | `api/model.py` (used by API, trainer, dashboard) | $50 | Flag when score × amount reaches this |
| `FEATURE_TTL_S` | `api/model.py` | 600 s | Must match the Feast ttl; used by the trainer to mirror serving |
| `SAVE_EVERY_S` | `trainer.py` | 10 s | How often a new model is published |

---

## Design decisions and trade-offs

| Decision | Alternative considered | Why this one |
|---|---|---|
| Flink SQL `OVER` window, one output per transaction | Tumbling/hopping windows updated every N seconds | Features update on every event, so the very next transaction sees them |
| Feast push source fed by a small sink | Flink writing to Redis directly | Feature definitions live in one registry and serve both online and offline use |
| Online learning (River) | Periodic batch retraining (scikit-learn) | Adapts within minutes to new fraud patterns and handles delayed labels naturally |
| One `build_features()` for API and trainer | Separate code paths | Prevents training/serving skew |
| Snapshot features at transaction time | Use features when the label arrives | Avoids data leakage from the future |
| Commit Kafka offsets after the write | Auto-commit | At-least-once: a crash replays data rather than losing it |
| Atomic file swap for the model | Writing `model.pkl` in place | The API never reads a half-written model; retries handle Windows file locks |
| Recall-leaning class weight | Unweighted training | Fraud is ~2% of labels; without weighting the model rarely flags anything |
| Expected-loss decision (score × amount) | Fixed probability threshold | Lowest expected cost in the ablation; reviews go to transactions where a miss is expensive |

---

## Limitations

- **Synthetic data.** Patterns are simulated; real fraud is more varied and labels arrive days later.
- **Single machine.** One Kafka broker, one Flink TaskManager, local Redis. No replication or high availability.
- **No Flink checkpoints.** The feature job restarts from the latest offset after a restart instead of resuming state.
- **Simple model.** Online logistic regression; tree-based or ensemble online models would likely do better.
- **Uncalibrated scores.** Class weighting inflates scores, so the decision cut-off is tuned empirically rather than
  derived from the review cost.
- **`is_outside_core_markets` is global.** It uses a fixed country list, not each user's own history.
- **Precision/recall are cumulative** since the trainer started, so they move slowly; AUC is rolling.
- **Single-host Compose deployment.** Everything runs on one Docker host; there are no resource limits, health-based
  restarts beyond `restart: unless-stopped`, or secrets management.

### Possible extensions

- Concept-drift detection (River ADWIN) with alerts when fraud patterns shift
- Flink checkpoints to durable storage for exactly-once recovery
- Point-in-time training sets from the offline store via `get_historical_features`
- Kubernetes manifests (or a Helm chart) with the Flink Kubernetes Operator

---

## Project structure

```
.
├── docker-compose.yml        # infrastructure; `--profile app` adds the five Python services
├── docker/
│   └── app.Dockerfile        # one image for all Python services
├── .dockerignore
├── .gitattributes            # keeps shell scripts LF for Linux containers
├── start.ps1                 # Windows start for Option B (services on the host)
├── requirements.txt          # runtime dependencies (Python 3.11, pinned)
├── requirements-dev.txt      # lint, tests and the offline experiment
├── ruff.toml
├── LICENSE                   # MIT
├── .github/workflows/ci.yml  # ruff + pytest on every push
├── producer/
│   └── producer.py           # simulated transactions + delayed labels
├── flink/
│   ├── Dockerfile            # Flink 1.20 + Kafka SQL connector + curl
│   ├── start-jobmanager.sh   # starts the JobManager and submits the feature job once
│   └── sql/features.sql      # 5-minute per-user features
├── feature_repo/
│   ├── feature_store.yaml    # Feast config (Redis online store)
│   ├── features.py           # entity, push source, feature view
│   ├── push_sink.py          # Kafka → Feast, at-least-once
│   ├── read_features.py      # online lookup from the command line
│   ├── make_seed.py          # seed file for the batch source
│   └── .feastignore
├── api/
│   ├── app.py                # FastAPI /predict + /health
│   ├── model.py              # model, shared feature recipe, ttl, decision rule, atomic save/load
│   └── bench.py              # latency benchmark
├── trainer/
│   └── trainer.py            # online learning from the label stream
├── dashboard/
│   └── app.py                # Streamlit live dashboard
├── experiments/
│   └── feature_ablation.py   # offline replay: rule vs txn-only vs streaming features
├── tests/
│   ├── test_model.py         # feature recipe, ttl, decision rule, save/load
│   └── test_producer.py      # event schema and fraud rate
└── docs/
    ├── ablation.md           # generated by experiments/feature_ablation.py
    ├── dashboard-1.png       # dashboard: KPIs and charts
    └── dashboard-2.png       # dashboard: alerts and risky users
```

Generated at runtime and not committed: `models/` (model, metrics, recent scores) and `feature_repo/data/`
(Feast registry and seed file).

---

## Troubleshooting

| Symptom | Fix |
|---|---|
| `no configuration file provided` | Run `docker compose` from the repo root |
| A Compose service keeps restarting | `docker compose logs <service> --tail 50`; most often Kafka or Redis was not ready yet and it recovers on its own |
| http://localhost:8081 refuses to connect | Flink is still starting or building; wait, or check `docker compose logs jobmanager --tail 30` |
| Ports 8000 or 8501 already in use | Option A and Option B are running at the same time; stop one of them |
| Dashboard says "No new metrics" | The trainer stopped; restart `python trainer.py` (it reloads the saved model) |
| API returns `fraud_probability: 0.5` and `"is_fraud": null` | The trainer has not saved a model yet; wait 1–2 minutes |
| Every feature is `NaN` for a user | No transactions from that user in the last 10 minutes (TTL), or the push sink is not running |
| `feast apply` fails to connect | Redis is not running; `docker compose up -d` first |
| PowerShell: "running scripts is disabled" | `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` |

---

## Tests and CI

Unit tests cover the shared feature recipe (missing, NaN and zero-average inputs, feature order), the ttl logic, the
decision rule, untrained-model detection, model save/load, and the producer's event schema. GitHub Actions runs
`ruff check` and `pytest` on every push using the lightweight `requirements-dev.txt` (no Kafka or Feast needed).

```bash
pip install -r requirements-dev.txt
ruff check .
pytest -q
python experiments/feature_ablation.py   # ~15 s, rewrites docs/ablation.md
```

---

## License

MIT. See [LICENSE](LICENSE).

---

## Tech stack

| Layer | Technology | Version |
|---|---|---|
| Message broker | Redpanda (Kafka API) | 24.2.7 |
| Stream processing | Apache Flink SQL + Kafka connector | 1.20.0, connector 3.3.0-1.20 |
| Feature store | Feast with Redis online store | Feast 0.68.0, Redis 7 |
| Online ML | River | 0.27.0 |
| Serving | FastAPI + uvicorn | 0.165.0, 0.55.0 |
| Dashboard | Streamlit + Plotly | 1.68.0, 7.2.0 |
| Testing | pytest, ruff, GitHub Actions | 8.4.2, 0.14.3 |
| Runtime | Docker Desktop, Python | Python 3.11 |
