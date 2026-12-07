# fraudstream: real-time fraud detection with streaming features and continuous learning

Card transactions stream through Kafka. **Flink SQL** computes behavioural features per user in real time,
**Feast** serves them from Redis in milliseconds, a **FastAPI** service scores each transaction, and the
model **keeps learning** from fraud labels that arrive 30 seconds later. A **Streamlit** dashboard shows the
model improving live.

![dashboard](docs/dashboard.png)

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
    T -->|model.pkl, hot-reloaded| A
    T -->|metrics| D[Streamlit dashboard]
    R --> D
```

## Results (measured on a laptop, Docker Desktop on Windows)

| Metric | Value |
|---|---|
| Prediction latency (feature lookup + model), p50 / p95 / p99 | **7.0 / 11.8 / 13.6 ms** |
| Throughput | ~20 transactions/s plus labels, sustained |
| Model rolling ROC AUC after ~1 hour of online learning (68,883 labels) | **0.97** |
| Recall / precision at threshold 0.5 | **0.80 / 0.29** |
| Fraud rate in the stream | ~2% (class-weighted ×10 in training) |

## What each part does

| Folder | Component | Role |
|---|---|---|
| `producer/` | Python + confluent-kafka | Simulates 500 card holders; ~2% compromised. Fraud and normal behaviour deliberately overlap (card-testing micro-charges, legitimate big purchases). Sends delayed labels like a chargeback feed |
| `flink/` | Flink 1.20 SQL | `OVER` window per user: transaction count, sum, average, max and risky-category count over the last 5 minutes, using event time + watermarks |
| `feature_repo/` | Feast 0.68 + Redis | Entity, push source and feature view as code (`feast apply`). The sink pushes the newest row per user and commits Kafka offsets only after a successful write (at-least-once) |
| `api/` | FastAPI + River | `/predict` combines request-time features with online features. One shared `build_features()` for serving and training. Hot-reloads the model with no downtime |
| `trainer/` | River online logistic regression | Point-in-time feature snapshots, progressive validation (score before learn), class weighting, atomic model saves |
| `dashboard/` | Streamlit + Plotly | Live AUC, precision, recall, fraud rate, latest alerts, riskiest users from Feast |

## Run it

Requires Docker Desktop and Python 3.11.

```powershell
python -m pip install uv
python -m uv venv $HOME\venvs\fraud311 --python 3.11
& $HOME\venvs\fraud311\Scripts\Activate.ps1
python -m ensurepip --upgrade
python -m pip install -r requirements.txt

cd feature_repo; python make_seed.py; feast apply; cd ..   # first time only
.\start.ps1      # containers, Flink job, producer, sink, API, trainer, dashboard
```

| URL | What |
|---|---|
| http://localhost:8501 | Live dashboard |
| http://localhost:8000/docs | Prediction API (try `/predict`) |
| http://localhost:8081 | Flink job graph |
| http://localhost:8080 | Kafka topics and messages |

## Design decisions

- **Training/serving skew prevention:** the API and trainer import the same `build_features()`. The trainer snapshots the features the API *would have seen* at transaction time, not the features at label time.
- **Label delay:** labels arrive 30 s after the transaction, so the trainer holds pending transactions and joins on `txn_id`.
- **Progressive validation:** every example is scored before the model learns from it, so live metrics are always on unseen data.
- **Event time and watermarks:** features use the timestamp inside the event, tolerating 5 s of out-of-order arrival, so replays and backlogs produce correct windows.
- **At-least-once delivery:** Kafka offsets are committed only after Feast confirms the write. A crash replays the batch instead of losing it.
- **Imbalanced classes:** fraud is ~2%. Positive examples are weighted ×10, trading precision for recall. The threshold is configurable.

## Possible extensions

- Flink checkpoints to durable storage for exactly-once recovery
- Concept-drift detection (River ADWIN) with alerts
- Offline store backfills and point-in-time training sets via `get_historical_features`
- Containerise the Python services and deploy to Kubernetes
