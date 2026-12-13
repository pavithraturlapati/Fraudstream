import random
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "producer"))
import producer  # noqa: E402

TXN_KEYS = {"txn_id", "user_id", "amount", "merchant_category", "country", "event_time"}


def test_transaction_and_label_schema():
    random.seed(0)
    users = producer.make_users()
    for _ in range(200):
        txn, label = producer.make_txn(users)
        assert set(txn) == TXN_KEYS
        assert txn["amount"] > 0
        assert txn["merchant_category"] in producer.CATEGORIES
        assert label == {"txn_id": txn["txn_id"], "user_id": txn["user_id"], "is_fraud": label["is_fraud"]}
        assert label["is_fraud"] in (0, 1)


def test_fraud_rate_is_low_but_present():
    random.seed(1)
    users = producer.make_users()
    labels = [producer.make_txn(users)[1]["is_fraud"] for _ in range(20_000)]
    rate = sum(labels) / len(labels)
    assert 0.005 < rate < 0.05
