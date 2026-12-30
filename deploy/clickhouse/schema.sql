-- Phanes Celestia tables. Apply with:
--   clickhouse-client --multiquery < deploy/clickhouse/schema.sql
--
-- Monthly partitions are enough: a process writes a sample every 10 seconds, so a month is only
-- a few million rows even with several processes, and latency reports add a few rows per window.
-- There is no TTL; capacity is watched by hand, as plan/database.md says.
--
-- `server` is the reporting machine (Osaka, Tokyo). In the code it is still a Celestia client,
-- because that is what it is to Phanes; the database names it after what it is to whoever reads
-- the samples later, and the row structs map their `client` field onto it.

CREATE TABLE IF NOT EXISTS Celestia.process_samples
(
    timestamp DateTime('UTC') CODEC(DoubleDelta, ZSTD(3)),
    received_at DateTime('UTC') CODEC(DoubleDelta, ZSTD(3)),
    server LowCardinality(String),
    process LowCardinality(String),
    sequence UInt64 CODEC(Delta, ZSTD(3)),
    sample_index UInt32,
    cpu_percent Float32 CODEC(Gorilla, ZSTD(3)),
    anonymous_memory_bytes UInt64 CODEC(ZSTD(3)),
    file_memory_bytes UInt64 CODEC(ZSTD(3)),
    shared_memory_bytes UInt64 CODEC(ZSTD(3)),
    open_file_descriptors UInt32,
    voluntary_context_switches_per_second Float32,
    involuntary_context_switches_per_second Float32,
    tcp_received_bytes_per_second Float32,
    tcp_sent_bytes_per_second Float32,
    thread_count UInt32,
    sampling_duration_microseconds UInt32
)
ENGINE = ReplacingMergeTree(received_at)
PARTITION BY toYYYYMM(timestamp)
ORDER BY (server, process, timestamp, sequence, sample_index)
-- A table setting, not a query setting: Phanes acks a batch only after the insert reached disk.
SETTINGS fsync_after_insert = 1;

CREATE TABLE IF NOT EXISTS Celestia.thread_samples
(
    timestamp DateTime('UTC') CODEC(DoubleDelta, ZSTD(3)),
    received_at DateTime('UTC') CODEC(DoubleDelta, ZSTD(3)),
    server LowCardinality(String),
    process LowCardinality(String),
    sequence UInt64 CODEC(Delta, ZSTD(3)),
    sample_index UInt32,
    thread_id UInt32,
    thread_name LowCardinality(String),
    cpu_percent Float32 CODEC(Gorilla, ZSTD(3)),
    voluntary_context_switches_per_second Float32,
    involuntary_context_switches_per_second Float32
)
ENGINE = ReplacingMergeTree(received_at)
PARTITION BY toYYYYMM(timestamp)
ORDER BY (server, process, timestamp, sequence, sample_index, thread_id)
-- A table setting, not a query setting: Phanes acks a batch only after the insert reached disk.
SETTINGS fsync_after_insert = 1;

-- One row per (window, ring) of a strategy's latency report. Only the window's percentiles are
-- stored, never the raw messages: the query compares windows by these values (the median across
-- windows), so the row is the report's per-ring entry. Rings with no samples in a window have no
-- row, and a window with no samples at all stores nothing. `window_start`/`window_end` are the
-- wall-clock bounds the strategy measured; `received_at` is when Phanes stored the batch.
-- `network_*` is NULL for every ring except BBO and for a BBO window with no positive samples;
-- negative samples are counted separately and do not clear the window's positive percentiles.
-- The repeated `server`, `process`, `commit_hash` and ring columns are `LowCardinality(String)`:
-- ClickHouse keeps one dictionary per part and a small index per row, so keeping the metadata in
-- every row is cheap and every query stays on one table. A metadata table with ids plus a Phanes
-- cache would add state, lookups and joins to save nothing measurable, and an `Enum` would use the
-- same index while fixing the value list in the schema.
CREATE TABLE IF NOT EXISTS Celestia.latency_reports
(
    window_start DateTime('UTC') CODEC(DoubleDelta, ZSTD(3)),
    window_end DateTime('UTC') CODEC(DoubleDelta, ZSTD(3)),
    received_at DateTime('UTC') CODEC(DoubleDelta, ZSTD(3)),
    server LowCardinality(String),
    process LowCardinality(String),
    commit_hash LowCardinality(String),
    exchange LowCardinality(String),
    underlying_type LowCardinality(String),
    market_data_type LowCardinality(String),
    sample_count UInt32,
    provider_p50_nanoseconds UInt64 CODEC(ZSTD(3)),
    provider_p90_nanoseconds UInt64 CODEC(ZSTD(3)),
    provider_p99_nanoseconds UInt64 CODEC(ZSTD(3)),
    provider_p999_nanoseconds UInt64 CODEC(ZSTD(3)),
    provider_max_nanoseconds UInt64 CODEC(ZSTD(3)),
    provider_wait_p50_nanoseconds UInt64 CODEC(ZSTD(3)),
    provider_wait_p90_nanoseconds UInt64 CODEC(ZSTD(3)),
    provider_wait_p99_nanoseconds UInt64 CODEC(ZSTD(3)),
    provider_wait_p999_nanoseconds UInt64 CODEC(ZSTD(3)),
    provider_wait_max_nanoseconds UInt64 CODEC(ZSTD(3)),
    provider_decode_p50_nanoseconds UInt64 CODEC(ZSTD(3)),
    provider_decode_p90_nanoseconds UInt64 CODEC(ZSTD(3)),
    provider_decode_p99_nanoseconds UInt64 CODEC(ZSTD(3)),
    provider_decode_p999_nanoseconds UInt64 CODEC(ZSTD(3)),
    provider_decode_max_nanoseconds UInt64 CODEC(ZSTD(3)),
    provider_parse_p50_nanoseconds UInt64 CODEC(ZSTD(3)),
    provider_parse_p90_nanoseconds UInt64 CODEC(ZSTD(3)),
    provider_parse_p99_nanoseconds UInt64 CODEC(ZSTD(3)),
    provider_parse_p999_nanoseconds UInt64 CODEC(ZSTD(3)),
    provider_parse_max_nanoseconds UInt64 CODEC(ZSTD(3)),
    provider_queue_p50_nanoseconds UInt64 CODEC(ZSTD(3)),
    provider_queue_p90_nanoseconds UInt64 CODEC(ZSTD(3)),
    provider_queue_p99_nanoseconds UInt64 CODEC(ZSTD(3)),
    provider_queue_p999_nanoseconds UInt64 CODEC(ZSTD(3)),
    provider_queue_max_nanoseconds UInt64 CODEC(ZSTD(3)),
    transport_p50_nanoseconds UInt64 CODEC(ZSTD(3)),
    transport_p90_nanoseconds UInt64 CODEC(ZSTD(3)),
    transport_p99_nanoseconds UInt64 CODEC(ZSTD(3)),
    transport_p999_nanoseconds UInt64 CODEC(ZSTD(3)),
    transport_max_nanoseconds UInt64 CODEC(ZSTD(3)),
    internal_p50_nanoseconds UInt64 CODEC(ZSTD(3)),
    internal_p90_nanoseconds UInt64 CODEC(ZSTD(3)),
    internal_p99_nanoseconds UInt64 CODEC(ZSTD(3)),
    internal_p999_nanoseconds UInt64 CODEC(ZSTD(3)),
    internal_max_nanoseconds UInt64 CODEC(ZSTD(3)),
    strategy_parse_p50_nanoseconds UInt64 CODEC(ZSTD(3)),
    strategy_parse_p90_nanoseconds UInt64 CODEC(ZSTD(3)),
    strategy_parse_p99_nanoseconds UInt64 CODEC(ZSTD(3)),
    strategy_parse_p999_nanoseconds UInt64 CODEC(ZSTD(3)),
    strategy_parse_max_nanoseconds UInt64 CODEC(ZSTD(3)),
    network_p50_nanoseconds Nullable(UInt64),
    network_p90_nanoseconds Nullable(UInt64),
    network_p99_nanoseconds Nullable(UInt64),
    network_p999_nanoseconds Nullable(UInt64),
    network_max_nanoseconds Nullable(UInt64),
    negative_network_sample_count UInt32,
    steal_percent Float32 CODEC(Gorilla, ZSTD(3))
)
ENGINE = ReplacingMergeTree(received_at)
PARTITION BY toYYYYMM(window_start)
ORDER BY (server, process, window_start, exchange, underlying_type, market_data_type)
-- A table setting, not a query setting: Phanes acks a batch only after the insert reached disk.
SETTINGS fsync_after_insert = 1;

-- `CREATE TABLE IF NOT EXISTS` leaves an existing table's settings alone, so apply the setting to
-- tables created before it was added.
ALTER TABLE Celestia.process_samples MODIFY SETTING fsync_after_insert = 1;
ALTER TABLE Celestia.thread_samples MODIFY SETTING fsync_after_insert = 1;
ALTER TABLE Celestia.latency_reports MODIFY SETTING fsync_after_insert = 1;
