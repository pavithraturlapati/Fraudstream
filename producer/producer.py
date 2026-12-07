"""Stream fake card transactions to Kafka, plus fraud labels that arrive later.

Topics:
  transactions  - one event per card transaction (what the model scores)
  labels        - the "truth" (fraud or not) for each transaction, sent
                  LABEL_DELAY_S seconds later, like a real chargeback feed.
                  Step 5 uses this to keep training the model.

Run:
  python producer/producer.py              # send to Kafka on localhost:19092
  python producer/producer.py --dry-run    # print to the terminal instead
"""
import argparse
import heapq
import json
import random
import time
import uuid
from datetime import datetime, timezone

N_USERS = 500
FRAUD_USER_SHARE = 0.03      # 3% of users are compromised at any moment
LABEL_DELAY_S = 30           # labels show up 30 s after the transaction
CATEGORIES = ["grocery", "fuel", "restaurant", "online", "electronics", "travel"]


def make_users():
    users = {}
    for uid in range(1, N_USERS + 1):
        users[uid] = {
            "avg_amount": random.uniform(10, 120),
            "home_country": random.choice(["US", "US", "US", "CA", "GB", "DE"]),
            "compromised": random.random() < FRAUD_USER_SHARE,
        }
    return users


def make_txn(users):
    uid = random.randint(1, N_USERS)
    u = users[uid]
    # Cards get stolen now and then; the bank blocks them fairly quickly.
    # These rates keep roughly 2-3% of users compromised at any moment.
    if u["compromised"]:
        if random.random() < 0.02:
            u["compromised"] = False
    elif random.random() < 0.0005:
        u["compromised"] = True

    is_fraud = u["compromised"] and random.random() < 0.6
    # Fraud and normal behaviour deliberately OVERLAP, like real data:
    # some fraud is tiny ("card testing"), some real customers make big purchases
    # or travel abroad. A model that scores 100% here would be a red flag.
    if is_fraud:
        if random.random() < 0.3:   # card testing: small charges to check the card works
            amount = round(random.uniform(1, 20), 2)
            category = "online"
        else:
            amount = round(random.uniform(80, 1500), 2)
            category = random.choice(["online", "electronics", "travel"]) if random.random() < 0.8 \
                else random.choice(CATEGORIES)
        country = random.choice(["NG", "RU", "BR", "CN"]) if random.random() < 0.5 else u["home_country"]
    else:
        if random.random() < 0.03:  # a legit big purchase (new laptop, flights)
            amount = round(random.uniform(150, 1500), 2)
            category = random.choice(["electronics", "travel", "online"])
        else:
            amount = round(max(1.0, random.gauss(u["avg_amount"], u["avg_amount"] * 0.4)), 2)
            category = random.choice(CATEGORIES)
        country = u["home_country"] if random.random() < 0.95 else random.choice(["FR", "MX", "JP", "BR"])

    txn = {
        "txn_id": str(uuid.uuid4()),
        "user_id": uid,
        "amount": amount,
        "merchant_category": category,
        "country": country,
        "event_time": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
    }
    label = {"txn_id": txn["txn_id"], "user_id": uid, "is_fraud": int(is_fraud)}
    return txn, label


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default="localhost:19092")
    p.add_argument("--rate", type=float, default=20, help="transactions per second")
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--max-events", type=int, default=0, help="stop after N (0 = forever)")
    args = p.parse_args()

    producer = None
    if not args.dry_run:
        from confluent_kafka import Producer
        producer = Producer({"bootstrap.servers": args.bootstrap})

    stats = {"delivered": 0, "failed": 0}

    def on_delivery(err, msg):
        # Kafka confirms every message asynchronously. Without this callback,
        # a message that never arrived (e.g. topic missing) fails silently.
        if err is not None:
            stats["failed"] += 1
            if stats["failed"] <= 3:
                print(f"DELIVERY FAILED to {msg.topic()}: {err}")
        else:
            stats["delivered"] += 1

    def send(topic, key, value):
        if args.dry_run:
            print(topic, json.dumps(value))
        else:
            producer.produce(topic, key=str(key), value=json.dumps(value), on_delivery=on_delivery)
            producer.poll(0)

    users = make_users()
    pending_labels = []  # min-heap of (due_time, seq, label)
    sent = 0
    seq = 0
    interval = 1.0 / args.rate
    print(f"Producing ~{args.rate}/s. Ctrl+C to stop.")
    try:
        while True:
            txn, label = make_txn(users)
            send("transactions", txn["user_id"], txn)
            heapq.heappush(pending_labels, (time.time() + LABEL_DELAY_S, seq, label))
            seq += 1

            now = time.time()
            while pending_labels and pending_labels[0][0] <= now:
                _, _, lab = heapq.heappop(pending_labels)
                send("labels", lab["user_id"], lab)

            sent += 1
            if sent % 200 == 0 and not args.dry_run:
                print(f"sent {sent} transactions | confirmed by Kafka: "
                      f"{stats['delivered']} ok, {stats['failed']} failed")
            if args.max_events and sent >= args.max_events:
                break
            time.sleep(interval)
    except KeyboardInterrupt:
        pass
    finally:
        if producer:
            producer.flush(5)


if __name__ == "__main__":
    main()
