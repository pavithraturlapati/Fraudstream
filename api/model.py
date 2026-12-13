"""Model definition and the feature recipe shared by the API and the trainer.

Both services import build_features() and features_as_of() from here, so the
features used for training and for serving are computed by the same code.
"""
import math
import pickle
import time
from datetime import datetime
from pathlib import Path

from river import compose, linear_model, optim, preprocessing

MODEL_PATH = Path(__file__).resolve().parent.parent / "models" / "model.pkl"

RISKY_CATEGORIES = {"online", "electronics", "travel"}
# Fixed set of the simulator's core markets. This is a global flag, not a
# per-user "home country" check (the API has no per-user country history).
CORE_MARKETS = {"US", "CA", "GB", "DE"}

# Must match the FeatureView ttl in feature_repo/features.py.
FEATURE_TTL_S = 600
# Flag a transaction when (fraud score x amount) reaches this many dollars.
# Tuned by experiments/feature_ablation.py to minimise expected cost (missed
# fraud = its amount, each review = $10). The score is not a calibrated
# probability (fraud is up-weighted 10x in training), so this is not $10.
DECISION_LOSS_USD = 50.0

ONLINE_FEATURES = [
    "user_features_5m:txn_count_5m",
    "user_features_5m:amount_sum_5m",
    "user_features_5m:amount_avg_5m",
    "user_features_5m:amount_max_5m",
    "user_features_5m:risky_category_count_5m",
]

TRANSACTION_FEATURES = ["log_amount", "is_risky_category", "is_outside_core_markets"]
STREAMING_FEATURES = [
    "txn_count_5m", "log_amount_sum_5m", "log_amount_max_5m",
    "risky_category_count_5m", "amount_vs_avg_5m",
]


def new_model():
    """Standardised online logistic regression, updated one example at a time."""
    return compose.Pipeline(
        preprocessing.StandardScaler(),
        linear_model.LogisticRegression(optimizer=optim.SGD(0.05)),
    )


def is_trained(model) -> bool:
    """True once the model has learned from at least one example."""
    return bool(model["LogisticRegression"].weights)


def decide(score: float, amount: float) -> bool:
    """Expected-loss decision rule used by the API, trainer metrics and dashboard."""
    return score * amount >= DECISION_LOSS_USD


def parse_event_time(value: str) -> datetime:
    """Parse Flink/producer timestamps ('2026-12-02 18:34:24.73', fraction optional)."""
    return datetime.fromisoformat(value)


def features_as_of(row: dict | None, event_time: str) -> dict:
    """Return a feature row as the online store would serve it at `event_time`.

    Rows older than FEATURE_TTL_S are treated as expired, matching Feast's ttl.
    """
    if not row:
        return {}
    age = (parse_event_time(event_time) - parse_event_time(row["event_time"])).total_seconds()
    return dict(row) if age <= FEATURE_TTL_S else {}


def build_features(txn: dict, online: dict, include_streaming: bool = True) -> dict:
    """Combine request-time fields with the user's online features.

    Missing or NaN online values (no recent activity, or ttl expired) become 0,
    and the user's average falls back to the current amount.
    """
    def num(key, default=0.0):
        v = online.get(key)
        if v is None or (isinstance(v, float) and math.isnan(v)):
            return default
        return float(v)

    amount = float(txn["amount"])
    features = {
        "log_amount": math.log1p(amount),
        "is_risky_category": float(txn.get("merchant_category") in RISKY_CATEGORIES),
        "is_outside_core_markets": float(txn.get("country") not in CORE_MARKETS),
    }
    if include_streaming:
        avg_5m = num("amount_avg_5m", default=amount)
        features.update({
            "txn_count_5m": num("txn_count_5m"),
            "log_amount_sum_5m": math.log1p(num("amount_sum_5m")),
            "log_amount_max_5m": math.log1p(num("amount_max_5m")),
            "risky_category_count_5m": num("risky_category_count_5m"),
            "amount_vs_avg_5m": amount / (avg_5m + 1.0),
        })
    return features


def atomic_write(path: Path, data: bytes):
    """Write via a temp file and rename, so readers never see a partial file.

    On Windows the rename fails while another process has the target open
    (e.g. the API reloading the model), so it is retried briefly.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_bytes(data)
    for _ in range(20):
        try:
            tmp.replace(path)
            return
        except PermissionError:
            time.sleep(0.05)
    print(f"warning: could not replace {path.name} (file busy); will retry next save")


def save_model(model, path: Path = MODEL_PATH):
    atomic_write(path, pickle.dumps(model))


def load_model(path: Path = MODEL_PATH):
    if path.exists():
        with open(path, "rb") as f:
            return pickle.load(f)
    return new_model()
