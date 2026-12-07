"""Continuous training: the model learns from every fraud label as it arrives.

Reads 3 Kafka topics:
  transactions   - remember each transaction + the user's features AS OF that moment
  user_features  - keep the latest features per user (mirrors what Feast serves)
  labels         - truth arrives ~30 s later -> score first, then learn, then forget

Every SAVE_EVERY_S seconds it saves models/model.pkl; the API hot-reloads it.
It also appends live metrics to models/metrics.jsonl (for the step 6 dashboard).

Run from the trainer folder:  python trainer.py
"""
import json
import sys
import time
from collections import deque
from pathlib import Path

from confluent_kafka import Consumer
from river import metrics

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "api"))
from model import MODEL_PATH, atomic_write, build_features, load_model, save_model  # noqa: E402

SAVE_EVERY_S = 10
FRAUD_WEIGHT = 10.0          # fraud is ~2% of data; count each fraud example 10x
THRESHOLD = 0.5
PENDING_TTL_S = 300          # forget transactions whose label never came
METRICS_PATH = MODEL_PATH.parent / "metrics.jsonl"
RECENT_PATH = MODEL_PATH.parent / "recent_scores.json"   # for the dashboard


def main():
    model = load_model()
    print("Loaded existing model" if MODEL_PATH.exists() else "Starting a fresh model")

    latest_features = {}     # user_id -> newest Flink feature row
    pending = {}             # txn_id -> (arrival_time, txn, features_as_of_txn)

    # "Progressive validation": score each example BEFORE learning from it,
    # so every metric is measured on data the model has never seen.
    auc = metrics.RollingROCAUC(window_size=2000)
    precision, recall = metrics.Precision(), metrics.Recall()
    n_labels = n_fraud = n_skipped = 0
    recent = deque(maxlen=500)   # last 500 scored transactions, shown on the dashboard

    consumer = Consumer({
        "bootstrap.servers": "localhost:19092",
        "group.id": "online-trainer",
        "auto.offset.reset": "latest",
    })
    consumer.subscribe(["transactions", "user_features", "labels"])
    print("Learning from Kafka ... Ctrl+C to stop.")

    last_save = time.time()
    try:
        while True:
            msg = consumer.poll(0.2)
            now = time.time()

            if msg is not None and msg.error() is None:
                topic, value = msg.topic(), json.loads(msg.value())

                if topic == "user_features":
                    latest_features[value["user_id"]] = value

                elif topic == "transactions":
                    # Snapshot what the API would have seen for this user right now.
                    snap = dict(latest_features.get(value["user_id"], {}))
                    pending[value["txn_id"]] = (now, value, snap)

                elif topic == "labels":
                    item = pending.pop(value["txn_id"], None)
                    if item is None:
                        n_skipped += 1          # label for a txn we never saw (e.g. at startup)
                    else:
                        _, txn, snap = item
                        x = build_features(txn, snap)
                        y = bool(value["is_fraud"])

                        proba = model.predict_proba_one(x).get(True, 0.0)
                        auc.update(y, proba)
                        precision.update(y, proba >= THRESHOLD)
                        recall.update(y, proba >= THRESHOLD)

                        recent.append({
                            "event_time": txn["event_time"], "user_id": txn["user_id"],
                            "amount": txn["amount"], "merchant_category": txn["merchant_category"],
                            "country": txn["country"], "fraud_probability": round(proba, 4),
                            "actually_fraud": y,
                        })
                        model.learn_one(x, y, w=FRAUD_WEIGHT if y else 1.0)
                        n_labels += 1
                        n_fraud += y

            if now - last_save >= SAVE_EVERY_S and n_labels > 0:
                save_model(model)
                # drop transactions whose label is overdue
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
                      f"recall {row['recall']:.3f} | waiting for label: {len(pending)}")
                last_save = now
    except KeyboardInterrupt:
        pass
    finally:
        if n_labels:
            save_model(model)
        consumer.close()


if __name__ == "__main__":
    main()
