"""Fraud scoring API.

POST /predict  {user_id, amount, merchant_category, country}
  1. fetch the user's live features from Feast (Redis)
  2. combine them with the transaction
  3. score with the model -> fraud probability

Run from the api folder:  uvicorn app:app --port 8000
Docs (clickable):         http://localhost:8000/docs
"""
import time
from pathlib import Path

from fastapi import FastAPI
from feast import FeatureStore
from pydantic import BaseModel, Field

from model import MODEL_PATH, ONLINE_FEATURES, build_features, load_model

FEATURE_REPO = Path(__file__).resolve().parent.parent / "feature_repo"
FRAUD_THRESHOLD = 0.5

app = FastAPI(title="fraudstream", description="Real-time fraud scoring with live Flink features")

# Expensive setup happens ONCE at startup, not per request (that's the cold start you saw).
store = FeatureStore(repo_path=str(FEATURE_REPO))
state = {"model": load_model(), "model_mtime": MODEL_PATH.stat().st_mtime if MODEL_PATH.exists() else 0.0}


def maybe_reload_model():
    """The trainer (step 5) rewrites model.pkl; pick up the new version without restarting."""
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
    return {"status": "ok", "model_trained": MODEL_PATH.exists()}


@app.post("/predict")
def predict(txn: Transaction):
    t0 = time.perf_counter()
    maybe_reload_model()

    online = store.get_online_features(
        features=ONLINE_FEATURES, entity_rows=[{"user_id": txn.user_id}]
    ).to_dict()
    online = {k: v[0] for k, v in online.items()}
    t_features = time.perf_counter()

    x = build_features(txn.model_dump(), online)
    proba = state["model"].predict_proba_one(x).get(True, 0.0)
    t_done = time.perf_counter()

    return {
        "user_id": txn.user_id,
        "fraud_probability": round(proba, 4),
        # An untrained model always says 0.5 (a coin flip), so don't pretend to decide.
        "is_fraud": (proba >= FRAUD_THRESHOLD) if MODEL_PATH.exists() else None,
        "model_trained": MODEL_PATH.exists(),
        "features": x,
        "latency_ms": {
            "feature_lookup": round((t_features - t0) * 1000, 2),
            "model": round((t_done - t_features) * 1000, 2),
            "total": round((t_done - t0) * 1000, 2),
        },
    }
