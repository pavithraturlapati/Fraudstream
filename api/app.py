"""Fraud scoring API.

POST /predict  {user_id, amount, merchant_category, country}
  1. fetch the user's online features from Feast (Redis)
  2. combine them with the request fields (model.build_features)
  3. score with the current model and apply the expected-loss decision rule

The model file is hot-reloaded when the trainer publishes a new version.

Usage (from api/):  uvicorn app:app --port 8000   (docs at /docs)
"""
import os
import time
from pathlib import Path

from fastapi import FastAPI
from feast import FeatureStore
from model import (
    DECISION_LOSS_USD,
    MODEL_PATH,
    ONLINE_FEATURES,
    build_features,
    decide,
    is_trained,
    load_model,
)
from pydantic import BaseModel, Field

FEATURE_REPO = Path(__file__).resolve().parent.parent / "feature_repo"

app = FastAPI(title="fraudstream", description="Real-time fraud scoring with streaming features")

# Loaded once at startup; per-request work is a Redis lookup and one model call.
os.environ.setdefault("REDIS_ADDR", "localhost:6379")
store = FeatureStore(repo_path=str(FEATURE_REPO))
state = {"model": load_model(), "model_mtime": MODEL_PATH.stat().st_mtime if MODEL_PATH.exists() else 0.0}


def maybe_reload_model():
    """Load a newer model.pkl if the trainer has replaced it since the last request."""
    if MODEL_PATH.exists():
        mtime = MODEL_PATH.stat().st_mtime
        if mtime != state["model_mtime"]:
            state["model"] = load_model()
            state["model_mtime"] = mtime


class Transaction(BaseModel):
    user_id: int = Field(examples=[233])
    amount: float = Field(gt=0, examples=[1450.0])
    merchant_category: str = Field(examples=["electronics"])
    country: str = Field(examples=["NG"])


@app.get("/health")
def health():
    maybe_reload_model()
    return {"status": "ok", "model_trained": is_trained(state["model"])}


@app.post("/predict")
def predict(txn: Transaction):
    t0 = time.perf_counter()
    maybe_reload_model()
    model = state["model"]

    online = store.get_online_features(
        features=ONLINE_FEATURES, entity_rows=[{"user_id": txn.user_id}]
    ).to_dict()
    online = {k: v[0] for k, v in online.items()}
    t_features = time.perf_counter()

    x = build_features(txn.model_dump(), online)
    score = model.predict_proba_one(x).get(True, 0.0)
    t_done = time.perf_counter()

    trained = is_trained(model)
    return {
        "user_id": txn.user_id,
        "fraud_probability": round(score, 4),
        "expected_loss_usd": round(score * txn.amount, 2),
        # An untrained model scores everything 0.5, so no decision is returned.
        "is_fraud": decide(score, txn.amount) if trained else None,
        "decision_rule": f"fraud_probability x amount >= ${DECISION_LOSS_USD:.0f}",
        "model_trained": trained,
        "features": x,
        "latency_ms": {
            "feature_lookup": round((t_features - t0) * 1000, 2),
            "model": round((t_done - t_features) * 1000, 2),
            "total": round((t_done - t0) * 1000, 2),
        },
    }
