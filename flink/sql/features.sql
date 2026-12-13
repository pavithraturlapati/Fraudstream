-- Per-user behavioural features over a 5-minute event-time window.
-- Emits one row per transaction to the "user_features" topic, which the
-- Feast push sink loads into the online store.

SET 'pipeline.name' = 'user-features-5m';
-- Idle partitions must not stall the watermark.
SET 'table.exec.source.idle-timeout' = '10 s';

-- Source: the transactions topic.
CREATE TABLE transactions (
  txn_id            STRING,
  user_id           INT,
  amount            DOUBLE,
  merchant_category STRING,
  country           STRING,
  event_time        TIMESTAMP(3),
  -- Tolerate up to 5 s of out-of-order arrival.
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'transactions',
  'properties.bootstrap.servers' = 'redpanda:9092',
  'properties.group.id' = 'flink-features',
  'scan.startup.mode' = 'latest-offset',
  'format' = 'json',
  'json.ignore-parse-errors' = 'true'
);

-- Sink: the user_features topic, keyed by user_id.
CREATE TABLE user_features (
  user_id                 INT,
  txn_id                  STRING,
  event_time              TIMESTAMP(3),
  amount                  DOUBLE,
  txn_count_5m            BIGINT,
  amount_sum_5m           DOUBLE,
  amount_avg_5m           DOUBLE,
  amount_max_5m           DOUBLE,
  risky_category_count_5m INT
) WITH (
  'connector' = 'kafka',
  'topic' = 'user_features',
  'properties.bootstrap.servers' = 'redpanda:9092',
  'key.format' = 'json',
  'key.fields' = 'user_id',
  'value.format' = 'json',
  'value.fields-include' = 'ALL'
);

-- Continuous query: one output row per input transaction.
INSERT INTO user_features
SELECT
  user_id,
  txn_id,
  event_time,
  amount,
  COUNT(*)    OVER w AS txn_count_5m,
  SUM(amount) OVER w AS amount_sum_5m,
  AVG(amount) OVER w AS amount_avg_5m,
  MAX(amount) OVER w AS amount_max_5m,
  SUM(CASE WHEN merchant_category IN ('online', 'electronics', 'travel') THEN 1 ELSE 0 END)
              OVER w AS risky_category_count_5m
FROM transactions
WINDOW w AS (
  PARTITION BY user_id
  ORDER BY event_time
  RANGE BETWEEN INTERVAL '5' MINUTE PRECEDING AND CURRENT ROW
);
