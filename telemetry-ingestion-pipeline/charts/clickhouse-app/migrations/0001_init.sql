CREATE TABLE IF NOT EXISTS action_requests
(
    ts            DateTime64(3) CODEC(DoubleDelta, ZSTD),
    tenant        LowCardinality(String),
    invocation_id UUID,
    request_id    UInt64,
    instance      LowCardinality(String),
    repo          LowCardinality(String),
    mnemonic      LowCardinality(String),
    method        LowCardinality(String),
    outcome       Enum8('hit' = 1, 'miss' = 2, 'executed' = 3, 'error' = 4),
    blob_size     UInt64 CODEC(T64, ZSTD),
    latency_ms    UInt32,
    queue_ms      Nullable(UInt32),
    sample_rate   UInt16
)
ENGINE = ReplacingMergeTree
PARTITION BY toDate(ts)
ORDER BY (tenant, repo, instance, mnemonic, toStartOfHour(ts), invocation_id, request_id)
TTL toDateTime(ts) + INTERVAL 30 DAY
SETTINGS non_replicated_deduplication_window = 10000;

CREATE TABLE IF NOT EXISTS action_counters
(
    hour     DateTime,
    tenant   LowCardinality(String),
    instance LowCardinality(String),
    repo     LowCardinality(String),
    mnemonic LowCardinality(String),
    method   LowCardinality(String),
    outcome  Enum8('hit' = 1, 'miss' = 2, 'executed' = 3, 'error' = 4),
    cnt      UInt64,
    bytes    UInt64
)
ENGINE = SummingMergeTree((cnt, bytes))
PARTITION BY toDate(hour)
ORDER BY (tenant, repo, instance, mnemonic, method, outcome, hour)
TTL hour + INTERVAL 13 MONTH
SETTINGS non_replicated_deduplication_window = 10000;

CREATE TABLE IF NOT EXISTS action_latency_hourly
(
    hour     DateTime,
    tenant   LowCardinality(String),
    repo     LowCardinality(String),
    mnemonic LowCardinality(String),
    outcome  Enum8('hit' = 1, 'miss' = 2, 'executed' = 3, 'error' = 4),
    q        AggregateFunction(quantilesTDigestWeighted(0.5, 0.95, 0.99), UInt32, UInt16)
)
ENGINE = AggregatingMergeTree
ORDER BY (tenant, repo, mnemonic, outcome, hour)
TTL hour + INTERVAL 13 MONTH
SETTINGS non_replicated_deduplication_window = 10000;

CREATE MATERIALIZED VIEW IF NOT EXISTS action_latency_hourly_mv TO action_latency_hourly AS
SELECT toStartOfHour(ts) AS hour, tenant, repo, mnemonic, outcome,
       quantilesTDigestWeightedState(0.5, 0.95, 0.99)(latency_ms, sample_rate) AS q
FROM action_requests
GROUP BY hour, tenant, repo, mnemonic, outcome;

CREATE TABLE IF NOT EXISTS dead_letter_events
(
    received     DateTime DEFAULT now(),
    kafka_offset Int64,
    reason       LowCardinality(String),
    event        String
)
ENGINE = MergeTree
ORDER BY (received, reason)
TTL received + INTERVAL 7 DAY
SETTINGS non_replicated_deduplication_window = 10000;
