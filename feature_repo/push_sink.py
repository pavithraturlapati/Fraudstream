"""Kafka -> Feast online store sink for Flink's user_features topic.

Keeps the newest row per user in each 1-second batch and commits Kafka offsets
only after the push succeeds (at-least-once).

Usage (from feature_repo/):  python push_sink.py
"""
import json
import os
import time

import pandas as pd
from confluent_kafka import Consumer
from feast import FeatureStore
from feast.data_source import PushMode

BATCH_SECONDS = 1.0      # push at most once per second
FEATURE_COLS = [
    "txn_count_5m", "amount_sum_5m", "amount_avg_5m",
    "amount_max_5m", "risky_category_count_5m",
]


def main():
    os.environ.setdefault("REDIS_ADDR", "localhost:6379")
    store = FeatureStore(repo_path=".")
    consumer = Consumer({
        "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "localhost:19092"),
        "group.id": "feast-push-sink",
        "auto.offset.reset": "latest",
        "enable.auto.commit": False,       # committed manually after each push
    })
    consumer.subscribe(["user_features"])
    print("Listening on Kafka topic user_features ... Ctrl+C to stop.")

    buffer, last_push, total = [], time.time(), 0
    try:
        while True:
            msg = consumer.poll(0.2)
            if msg is not None and msg.error() is None:
                buffer.append(json.loads(msg.value()))

            if buffer and time.time() - last_push >= BATCH_SECONDS:
                df = pd.DataFrame(buffer)
                df["event_time"] = pd.to_datetime(df["event_time"], utc=True, format="ISO8601")
                # The online store only keeps the latest value per user.
                df = df.sort_values("event_time").groupby("user_id").tail(1)
                df = df[["user_id", "event_time", *FEATURE_COLS]]
                df["txn_count_5m"] = df["txn_count_5m"].astype("int64")
                df["risky_category_count_5m"] = df["risky_category_count_5m"].astype("int64")

                store.push("user_features_push", df, to=PushMode.ONLINE)
                consumer.commit(asynchronous=False)

                total += len(buffer)
                print(f"pushed {len(df):>3} users ({len(buffer):>3} rows) | total rows {total}")
                buffer, last_push = [], time.time()
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
