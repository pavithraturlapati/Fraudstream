"""Prepare the Feast repo: write the batch-source seed file, then run `feast apply`.

The Redis address comes from REDIS_ADDR (feature_store.yaml reads ${REDIS_ADDR});
it defaults to localhost:6379 for host runs. Docker Compose sets it to redis:6379.

Usage (from feature_repo/):  python setup_store.py
"""
import os
import subprocess
import sys
from pathlib import Path

import pandas as pd

HERE = Path(__file__).resolve().parent


def write_seed():
    """One-row parquet file that gives the Feast batch source its schema."""
    (HERE / "data").mkdir(exist_ok=True)
    df = pd.DataFrame(
        {
            "user_id": pd.Series([0], dtype="int64"),
            "event_time": pd.to_datetime(["2026-01-01T00:00:00Z"]),
            "txn_count_5m": pd.Series([0], dtype="int64"),
            "amount_sum_5m": [0.0],
            "amount_avg_5m": [0.0],
            "amount_max_5m": [0.0],
            "risky_category_count_5m": pd.Series([0], dtype="int64"),
        }
    )
    df.to_parquet(HERE / "data" / "user_features_seed.parquet", index=False)
    print("wrote data/user_features_seed.parquet")


def main():
    os.environ.setdefault("REDIS_ADDR", "localhost:6379")
    write_seed()
    result = subprocess.run([sys.executable, "-m", "feast.cli.cli", "apply"], cwd=HERE)
    sys.exit(result.returncode)


if __name__ == "__main__":
    main()
