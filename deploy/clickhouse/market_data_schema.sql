-- Tables of the market data recorder. Apply to the database named in its irminsul config:
--   clickhouse-client --multiquery --database market_data < deploy/clickhouse/market_data_schema.sql
--
-- `klines` keeps every completed k line, including the history the recorder fetches through
-- `/k_line_history` at startup; `ReplacingMergeTree` collapses the rows a restart inserts again. `order_books`
-- keeps every order book whose exchange time is within ten seconds after a live k line close.
-- Both tables are partitioned by day so a manual sync can drop whole partitions afterwards.
-- There is no TTL and no received time: capacity is watched and pruned by hand.

CREATE TABLE IF NOT EXISTS klines
(
    exchange LowCardinality(String),
    base LowCardinality(String),
    quote LowCardinality(String),
    underlying_type LowCardinality(String),
    open_time DateTime64(9, 'UTC') CODEC(DoubleDelta, ZSTD(3)),
    close_time DateTime64(9, 'UTC') CODEC(DoubleDelta, ZSTD(3)),
    open_price Decimal128(12) CODEC(ZSTD(3)),
    high_price Decimal128(12) CODEC(ZSTD(3)),
    low_price Decimal128(12) CODEC(ZSTD(3)),
    close_price Decimal128(12) CODEC(ZSTD(3)),
    base_volume Decimal128(12) CODEC(ZSTD(3)),
    quote_volume Decimal128(12) CODEC(ZSTD(3))
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMMDD(open_time)
ORDER BY (exchange, base, quote, underlying_type, open_time)
SETTINGS fsync_after_insert = 1;

CREATE TABLE IF NOT EXISTS order_books
(
    exchange LowCardinality(String),
    base LowCardinality(String),
    quote LowCardinality(String),
    underlying_type LowCardinality(String),
    exchange_time DateTime64(9, 'UTC') CODEC(DoubleDelta, ZSTD(3)),
    sequence UInt64 CODEC(Delta, ZSTD(3)),
    bid_prices Array(Decimal128(12)) CODEC(ZSTD(3)),
    bid_sizes Array(Decimal128(12)) CODEC(ZSTD(3)),
    ask_prices Array(Decimal128(12)) CODEC(ZSTD(3)),
    ask_sizes Array(Decimal128(12)) CODEC(ZSTD(3))
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMMDD(exchange_time)
ORDER BY (exchange, base, quote, underlying_type, exchange_time, sequence)
SETTINGS fsync_after_insert = 1;
