"""Feature definitions: WHAT features exist, WHO they describe, WHERE they come from.

`feast apply` reads this file and registers everything in the registry.
"""
from datetime import timedelta

from feast import Entity, FeatureView, Field, FileSource, PushSource
from feast.types import Float64, Int64
from feast.value_type import ValueType

# The "who": every feature row belongs to one user.
user = Entity(
    name="user",
    join_keys=["user_id"],
    value_type=ValueType.INT64,
    description="A card holder",
)

# Historical copy of the features (used later for training / backfills).
batch_source = FileSource(
    name="user_features_batch",
    path="data/user_features_seed.parquet",
    timestamp_field="event_time",
)

# The "where": our Kafka->Feast sink PUSHES fresh rows here in real time.
push_source = PushSource(
    name="user_features_push",
    batch_source=batch_source,
)

# The "what": the 5 features Flink computes.
user_features_5m = FeatureView(
    name="user_features_5m",
    entities=[user],
    ttl=timedelta(minutes=10),   # older than 10 min = stale, served as null
    schema=[
        Field(name="txn_count_5m", dtype=Int64),
        Field(name="amount_sum_5m", dtype=Float64),
        Field(name="amount_avg_5m", dtype=Float64),
        Field(name="amount_max_5m", dtype=Float64),
        Field(name="risky_category_count_5m", dtype=Int64),
    ],
    online=True,
    source=push_source,
)
