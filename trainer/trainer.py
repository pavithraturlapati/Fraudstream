"""Online trainer: learns from every fraud label as it arrives.

Consumes three topics:
  transactions   store each transaction with the features the online store would
                 have served for that user at that moment
  user_features  Flink's feature rows, kept per user with their arrival time
  labels         ground truth (~30 s later): score, update metrics, then learn

Every SAVE_EVERY_S seconds it publishes models/model.pkl (hot-reloaded by the API),
appends a line to models/metrics.jsonl and writes models/recent_scores.json for
the dashboard.

Usage (from trainer/):  python trainer.py
"""
import json
import os
import sys
import time
from collections import defaultdict, deque
from pathlib import Path

from confluent_kafka import Consumer
from river import metrics

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "api"))
from model import (  # noqa: E402
    MODEL_PATH,
    atomic_write,
    build_features,
    decide,
    features_as_of,
    is_trained,
    load_model,
    save_model,
)

SAVE_EVERY_S = 10
FRAUD_WEIGHT = 10.0          # fraud is ~2% of labels; up-weight positives
PENDING_TTL_S = 300          # drop transactions whose label never arrives
PUSH_DELAY_S = 1.0           # push_sink.py batches writes to Redis once per second
METRICS_PATH = MODEL_PATH.parent / "metrics.jsonl"
RECENT_PATH = MODEL_PATH.parent / "recent_scores.json"


def served_features(rows: deque, now: float, event_time: str) -> dict:
    """Newest row that would already be in Redis at `now`, subject to the Feast ttl."""
    visible = None
    for arrived, row in rows:
        if arrived <= now - PUSH_DELAY_S:
            visible = row
    return features_as_of(visible, event_time)


def main():
    model = load_model()
    print("Loaded existing model" if is_trained(model) else "Starting a fresh model")

    feature_rows = defaultdict(lambda: deque(maxlen=4))   # user_id -> (arrival time, row)
    pending = {}                                           # txn_id -> (arrival time, txn, features)

    # Progressive validation: each example is scored before the model learns from it.
    auc = metrics.RollingROCAUC(window_size=2000)
    precision, recall = metrics.Precision(), metrics.Recall()
    n_labels = n_fraud = n_unmatched = 0
    recent = deque(maxlen=500)

    consumer = Consumer({
        "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "localhost:19092"),
        "group.id": "online-trainer",
        "auto.offset.reset": "latest",
    })
    consumer.subscribe(["transactions", "user_features", "labels"])
    print("Consuming transactions, user_features, labels ... Ctrl+C to stop.")

    last_save = time.time()
    try:
        while True:
            msg = consumer.poll(0.2)
            now = time.time()

            if msg is not None and msg.error() is None:
                topic, value = msg.topic(), json.loads(msg.value())

                if topic == "user_features":
                    feature_rows[value["user_id"]].append((now, value))

                elif topic == "transactions":
                    snap = served_features(feature_rows[value["user_id"]], now, value["event_time"])
                    pending[value["txn_id"]] = (now, value, snap)

                elif topic == "labels":
                    item = pending.pop(value["txn_id"], None)
                    if item is None:
                        n_unmatched += 1        # transaction arrived before the trainer started
                    else:
                        _, txn, snap = item
                        x = build_features(txn, snap)
                        y = bool(value["is_fraud"])

                        score = model.predict_proba_one(x).get(True, 0.0)
                        flagged = decide(score, txn["amount"])
                        auc.update(y, score)
                        precision.update(y, flagged)
                        recall.update(y, flagged)

                        recent.append({
                            "event_time": txn["event_time"], "user_id": txn["user_id"],
                            "amount": txn["amount"], "merchant_category": txn["merchant_category"],
                            "country": txn["country"], "fraud_probability": round(score, 4),
                            "flagged": flagged, "actually_fraud": y,
                        })
                        model.learn_one(x, y, w=FRAUD_WEIGHT if y else 1.0)
                        n_labels += 1
                        n_fraud += y

            if now - last_save >= SAVE_EVERY_S and n_labels > 0:
                save_model(model)
                for tid in [t for t, (ts, _, _) in pending.items() if now - ts > PENDING_TTL_S]:
                    del pending[tid]
                row = {
                    "ts": round(now, 1),
                    "labels": n_labels,
                    "fraud_labels": n_fraud,
                    "rolling_auc": round(auc.get(), 4),
                    "precision": round(precision.get(), 4),
                    "recall": round(recall.get(), 4),
                }
                with open(METRICS_PATH, "a") as f:
                    f.write(json.dumps(row) + "\n")
                atomic_write(RECENT_PATH, json.dumps(list(recent)).encode())
                print(f"saved model | labels {n_labels} (fraud {n_fraud}) | "
                      f"AUC {row['rolling_auc']:.3f} | precision {row['precision']:.3f} | "
                      f"recall {row['recall']:.3f} | awaiting label: {len(pending)}")
                last_save = now
    except KeyboardInterrupt:
        pass
    finally:
        if n_labels:
            save_model(model)
        consumer.close()


if __name__ == "__main__":
    main()
