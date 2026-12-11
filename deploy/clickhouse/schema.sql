-- Phanes Celestia tables. Apply with:
--   clickhouse-client --multiquery < deploy/clickhouse/schema.sql
--
-- Monthly partitions are enough: one reporter writes a sample every 10 seconds, so a month is
-- only a few million rows even with several processes. There is no TTL; capacity is watched by
-- hand, as plan/database.md says.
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

-- `CREATE TABLE IF NOT EXISTS` leaves an existing table's settings alone, so apply the setting to
-- tables created before it was added.
ALTER TABLE Celestia.process_samples MODIFY SETTING fsync_after_insert = 1;
ALTER TABLE Celestia.thread_samples MODIFY SETTING fsync_after_insert = 1;
