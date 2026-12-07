-- Step 2: real-time features per user, computed by Flink SQL.
-- For EVERY incoming transaction, look back 5 minutes at that same user's
-- transactions and compute behaviour features. Results go to Kafka topic
-- "user_features", which Feast picks up in step 3.

SET 'pipeline.name' = 'user-features-5m';
-- If a Kafka partition gets no data for 10 s, don't let it hold back event time.
SET 'table.exec.source.idle-timeout' = '10 s';

-- 1) SOURCE: a table that is really the "transactions" Kafka topic.
CREATE TABLE transactions (
  txn_id            STRING,
  user_id           INT,
  amount            DOUBLE,
  merchant_category STRING,
  country           STRING,
  event_time        TIMESTAMP(3),
  -- Watermark: "events can arrive up to 5 s out of order; after that, move on."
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

-- 2) SINK: a table that is really the "user_features" Kafka topic.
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

-- 3) THE JOB: runs forever, one output row per input transaction.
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
