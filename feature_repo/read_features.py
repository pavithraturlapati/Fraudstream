"""Look up live features for a few users - exactly what the API will do in step 4.

Run from the feature_repo folder:  python read_features.py 233 17 42
"""
import sys
import time

from feast import FeatureStore

def main():
    store = FeatureStore(repo_path=".")
    user_ids = [int(u) for u in sys.argv[1:]] or [1, 2, 3, 4, 5]

    start = time.perf_counter()
    result = store.get_online_features(
        features=[
            "user_features_5m:txn_count_5m",
            "user_features_5m:amount_sum_5m",
            "user_features_5m:amount_avg_5m",
            "user_features_5m:amount_max_5m",
            "user_features_5m:risky_category_count_5m",
        ],
        entity_rows=[{"user_id": u} for u in user_ids],
    ).to_df()
    ms = (time.perf_counter() - start) * 1000

    print(result.to_string(index=False))
    print(f"\nlookup took {ms:.1f} ms for {len(user_ids)} users")


if __name__ == "__main__":
    main()
