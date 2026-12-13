"""Write a one-row parquet file that gives the Feast batch source its schema.

Usage (from feature_repo/, once before `feast apply`):  python make_seed.py
"""
from pathlib import Path

import pandas as pd


def main():
    Path("data").mkdir(exist_ok=True)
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
    df.to_parquet("data/user_features_seed.parquet", index=False)
    print("wrote data/user_features_seed.parquet")


if __name__ == "__main__":
    main()
