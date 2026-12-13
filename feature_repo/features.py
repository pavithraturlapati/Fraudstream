"""Feast definitions for the per-user streaming features.

Registered with `feast apply`.
"""
from datetime import timedelta

from feast import Entity, FeatureView, Field, FileSource, PushSource
from feast.types import Float64, Int64
from feast.value_type import ValueType

# Every feature row is keyed by user_id.
user = Entity(
    name="user",
    join_keys=["user_id"],
    value_type=ValueType.INT64,
    description="A card holder",
)

# Offline copy, required by Feast as the push source's batch source.
batch_source = FileSource(
    name="user_features_batch",
    path="data/user_features_seed.parquet",
    timestamp_field="event_time",
)

# Rows are pushed by push_sink.py as Flink emits them.
push_source = PushSource(
    name="user_features_push",
    batch_source=batch_source,
)

# The five features produced by flink/sql/features.sql.
user_features_5m = FeatureView(
    name="user_features_5m",
    entities=[user],
    ttl=timedelta(minutes=10),   # rows older than this are served as null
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
