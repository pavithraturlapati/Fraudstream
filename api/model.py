"""The model + the exact feature recipe, shared by the API (step 4) and the trainer (step 5).

Keeping this in ONE file means the API and the trainer can never compute
features differently (no training/serving skew).
"""
import math
import pickle
import time
from pathlib import Path

from river import compose, linear_model, optim, preprocessing

MODEL_PATH = Path(__file__).resolve().parent.parent / "models" / "model.pkl"
RISKY_CATEGORIES = {"online", "electronics", "travel"}
HOME_COUNTRIES = {"US", "CA", "GB", "DE"}

ONLINE_FEATURES = [
    "user_features_5m:txn_count_5m",
    "user_features_5m:amount_sum_5m",
    "user_features_5m:amount_avg_5m",
    "user_features_5m:amount_max_5m",
    "user_features_5m:risky_category_count_5m",
]


def new_model():
    """Online logistic regression: learns one example at a time, forever."""
    return compose.Pipeline(
        preprocessing.StandardScaler(),
        linear_model.LogisticRegression(optimizer=optim.SGD(0.05)),
    )


def build_features(txn: dict, online: dict) -> dict:
    """Combine the transaction itself with the user's live features from Feast.

    `online` values can be None when the user has no recent activity (TTL expired).
    """
    def num(key, default=0.0):
        v = online.get(key)
        return default if v is None or (isinstance(v, float) and math.isnan(v)) else float(v)

    amount = float(txn["amount"])
    avg_5m = num("amount_avg_5m", default=amount)
    return {
        # from the transaction (known at request time)
        "log_amount": math.log1p(amount),
        "is_risky_category": float(txn.get("merchant_category") in RISKY_CATEGORIES),
        "is_foreign_country": float(txn.get("country") not in HOME_COUNTRIES),
        # from Flink -> Feast (the user's last 5 minutes)
        "txn_count_5m": num("txn_count_5m"),
        "log_amount_sum_5m": math.log1p(num("amount_sum_5m")),
        "log_amount_max_5m": math.log1p(num("amount_max_5m")),
        "risky_category_count_5m": num("risky_category_count_5m"),
        # how unusual is THIS amount for THIS user right now?
        "amount_vs_avg_5m": amount / (avg_5m + 1.0),
    }


def atomic_write(path: Path, data: bytes):
    """Write to a temp file, then swap it in, so readers never see a half-written file.

    On Windows the swap fails if another process has the file open at that exact
    moment (e.g. the API reloading the model), so retry briefly.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_bytes(data)
    for attempt in range(20):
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
