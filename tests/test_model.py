import math
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "api"))
from model import (  # noqa: E402
    DECISION_LOSS_USD,
    FEATURE_TTL_S,
    STREAMING_FEATURES,
    TRANSACTION_FEATURES,
    build_features,
    decide,
    features_as_of,
    is_trained,
    load_model,
    new_model,
    save_model,
)

TXN = {"user_id": 1, "amount": 100.0, "merchant_category": "electronics", "country": "NG"}
ONLINE = {
    "txn_count_5m": 4, "amount_sum_5m": 400.0, "amount_avg_5m": 100.0,
    "amount_max_5m": 250.0, "risky_category_count_5m": 3,
}


def test_feature_names_and_order_are_stable():
    assert list(build_features(TXN, ONLINE)) == TRANSACTION_FEATURES + STREAMING_FEATURES
    assert list(build_features(TXN, ONLINE, include_streaming=False)) == TRANSACTION_FEATURES


def test_request_fields():
    x = build_features(TXN, ONLINE)
    assert x["log_amount"] == pytest.approx(math.log1p(100.0))
    assert x["is_risky_category"] == 1.0
    assert x["is_outside_core_markets"] == 1.0
    local = build_features({**TXN, "merchant_category": "grocery", "country": "US"}, ONLINE)
    assert local["is_risky_category"] == 0.0
    assert local["is_outside_core_markets"] == 0.0


def test_missing_online_features_default_to_zero():
    x = build_features(TXN, {})
    assert x["txn_count_5m"] == 0.0
    assert x["log_amount_sum_5m"] == 0.0
    # with no history the user's average falls back to the current amount
    assert x["amount_vs_avg_5m"] == pytest.approx(100.0 / 101.0)


@pytest.mark.parametrize("missing", [None, float("nan")])
def test_none_and_nan_are_treated_as_missing(missing):
    online = {k: missing for k in ONLINE}
    assert build_features(TXN, online) == build_features(TXN, {})


def test_zero_average_does_not_divide_by_zero():
    x = build_features(TXN, {**ONLINE, "amount_avg_5m": 0.0})
    assert x["amount_vs_avg_5m"] == pytest.approx(100.0)
    assert all(math.isfinite(v) for v in x.values())


def test_features_as_of_applies_ttl():
    row = {"event_time": "2026-12-02 18:00:00.000", **ONLINE}
    assert features_as_of(row, "2026-12-02 18:05:00.000") == row
    assert features_as_of(row, "2026-12-02 18:00:00") == row   # Flink omits a zero fraction
    expired = f"2026-12-02 18:{FEATURE_TTL_S // 60:02d}:00.001"
    assert features_as_of(row, expired) == {}
    assert features_as_of(None, "2026-12-02 18:00:00") == {}


def test_decide_is_expected_loss():
    assert decide(0.5, 2 * DECISION_LOSS_USD)
    assert not decide(0.5, 1.9 * DECISION_LOSS_USD)
    assert not decide(0.99, 1.0)          # tiny amounts are never worth a review


def test_untrained_then_trained():
    model = new_model()
    assert not is_trained(model)
    assert model.predict_proba_one(build_features(TXN, ONLINE))[True] == pytest.approx(0.5)
    model.learn_one(build_features(TXN, ONLINE), True)
    assert is_trained(model)


def test_save_and_load_roundtrip(tmp_path):
    model = new_model()
    for amount, y in [(10.0, False), (900.0, True), (20.0, False)]:
        model.learn_one(build_features({**TXN, "amount": amount}, ONLINE), y)
    path = tmp_path / "model.pkl"
    save_model(model, path)
    loaded = load_model(path)
    x = build_features(TXN, ONLINE)
    assert loaded.predict_proba_one(x) == pytest.approx(model.predict_proba_one(x))
    assert not list(tmp_path.glob("*.tmp"))


def test_load_model_without_file_returns_untrained(tmp_path):
    assert not is_trained(load_model(tmp_path / "missing.pkl"))
