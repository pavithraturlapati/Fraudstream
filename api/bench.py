"""Latency benchmark for POST /predict: N sequential requests, reports p50 / p95 / p99.

Usage (from api/, with the API running):  python bench.py
"""
import os
import random
import statistics
import time

import requests

URL = os.environ.get("API_URL", "http://localhost:8000/predict")
N = 300

latencies = []
session = requests.Session()   # one keep-alive connection
for _ in range(N):
    body = {
        "user_id": random.randint(1, 500),
        "amount": round(random.uniform(5, 1500), 2),
        "merchant_category": random.choice(["grocery", "fuel", "online", "electronics"]),
        "country": random.choice(["US", "US", "GB", "NG"]),
    }
    t0 = time.perf_counter()
    r = session.post(URL, json=body, timeout=5)
    r.raise_for_status()
    latencies.append((time.perf_counter() - t0) * 1000)

latencies.sort()
pct = lambda p: latencies[int(p / 100 * (len(latencies) - 1))]
print(f"{N} requests")
print(f"p50 {pct(50):.1f} ms | p95 {pct(95):.1f} ms | p99 {pct(99):.1f} ms | mean {statistics.mean(latencies):.1f} ms")
