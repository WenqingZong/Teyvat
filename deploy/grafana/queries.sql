-- Server CPU
SELECT
    $__timeInterval(timestamp) AS time,
    server,
    process,
    avg(cpu_percent) AS cpu_percent
FROM Celestia.process_samples FINAL
WHERE $__timeFilter(timestamp)
  AND $__conditionalAll(server IN (${server:singlequote}), $server)
  AND $__conditionalAll(process IN (${process:singlequote}), $process)
GROUP BY time, server, process
ORDER BY time

-- Server Memory
SELECT
    $__timeInterval(timestamp) AS time,
    server,
    process,
    avg(anonymous_memory_bytes) AS anon,
    avg(file_memory_bytes) AS file_memory,
    avg(shared_memory_bytes) AS shmem
FROM Celestia.process_samples FINAL
WHERE $__timeFilter(timestamp)
  AND $__conditionalAll(server IN (${server:singlequote}), $server)
  AND $__conditionalAll(process IN (${process:singlequote}), $process)
GROUP BY time, server, process
ORDER BY time

-- Server Network
SELECT
    $__timeInterval(timestamp) AS time,
    server,
    process,
    avg(tcp_received_bytes_per_second) AS received,
    avg(tcp_sent_bytes_per_second) AS sent
FROM Celestia.process_samples FINAL
WHERE $__timeFilter(timestamp)
  AND $__conditionalAll(server IN (${server:singlequote}), $server)
  AND $__conditionalAll(process IN (${process:singlequote}), $process)
GROUP BY time, server, process
ORDER BY time

-- Thread CPU
SELECT
    $__timeInterval(timestamp) AS time,
    server,
    process,
    concat(thread_name, ' #', toString(thread_id)) AS thread,
    avg(cpu_percent) AS cpu_percent
FROM Celestia.thread_samples FINAL
WHERE $__timeFilter(timestamp)
  AND $__conditionalAll(server IN (${server:singlequote}), $server)
  AND $__conditionalAll(process IN (${process:singlequote}), $process)
GROUP BY time, server, process, thread
ORDER BY time

-- Thread Context Switches
SELECT
    $__timeInterval(timestamp) AS time,
    server,
    process,
    concat(thread_name, ' #', toString(thread_id)) AS thread,
    avg(voluntary_context_switches_per_second) AS voluntary,
    avg(involuntary_context_switches_per_second) AS involuntary
FROM Celestia.thread_samples FINAL
WHERE $__timeFilter(timestamp)
  AND $__conditionalAll(server IN (${server:singlequote}), $server)
  AND $__conditionalAll(process IN (${process:singlequote}), $process)
GROUP BY time, server, process, thread
ORDER BY time

-- Latency reports (`Celestia.latency_reports`). One point per window and ring; the value is the
-- window's percentile, stored in nanoseconds and shown here in microseconds. The panels' time
-- ranges and Time shifts select the windows.
--
-- Dashboard variables (Query type, single-select; no Include All):
--   server, process: the same variables as the process panels, or
--     SELECT DISTINCT server  FROM Celestia.latency_reports FINAL ORDER BY server
--     SELECT DISTINCT process FROM Celestia.latency_reports FINAL ORDER BY process
--   ring:
--     SELECT DISTINCT concat(exchange, '/', underlying_type, '/', market_data_type) AS ring
--     FROM Celestia.latency_reports FINAL ORDER BY ring
--   percentile: Custom, single-select, options p90 / p99 / p99.9 / max

-- Latency p50 lines: provider phases, transport, internal and strategy_parse in microseconds.
SELECT
    window_start AS time,
    server,
    process,
    concat(exchange, '/', underlying_type, '/', market_data_type) AS ring,
    metric,
    value / 1000.0 AS microseconds
FROM Celestia.latency_reports FINAL
ARRAY JOIN
    ['provider', 'provider_wait', 'provider_decode', 'provider_parse', 'provider_queue', 'transport', 'internal', 'strategy_parse'] AS metric,
    [
        provider_p50_nanoseconds,
        provider_wait_p50_nanoseconds,
        provider_decode_p50_nanoseconds,
        provider_parse_p50_nanoseconds,
        provider_queue_p50_nanoseconds,
        transport_p50_nanoseconds,
        internal_p50_nanoseconds,
        strategy_parse_p50_nanoseconds
    ] AS value
WHERE $__timeFilter(window_start)
  AND $__conditionalAll(server IN (${server:singlequote}), $server)
  AND $__conditionalAll(process IN (${process:singlequote}), $process)
  AND $__conditionalAll(concat(exchange, '/', underlying_type, '/', market_data_type) IN (${ring:singlequote}), $ring)
ORDER BY time, server, process, ring, metric

-- Latency p50 shares: provider phases, transport and strategy parse at p50, normalized by their
-- own sum. Percentiles are not additive, so use the shares only for their relative sizes, not to
-- reconcile with internal.
SELECT
    window_start AS time,
    server,
    process,
    concat(exchange, '/', underlying_type, '/', market_data_type) AS ring,
    concat(metric, ' share') AS metric,
    value * 100.0 / nullIf(
        provider_wait_p50_nanoseconds + provider_decode_p50_nanoseconds
            + provider_parse_p50_nanoseconds + provider_queue_p50_nanoseconds
            + transport_p50_nanoseconds + strategy_parse_p50_nanoseconds,
        0
    ) AS percent
FROM Celestia.latency_reports FINAL
ARRAY JOIN
    ['provider_wait', 'provider_decode', 'provider_parse', 'provider_queue', 'transport', 'strategy_parse'] AS metric,
    [
        provider_wait_p50_nanoseconds,
        provider_decode_p50_nanoseconds,
        provider_parse_p50_nanoseconds,
        provider_queue_p50_nanoseconds,
        transport_p50_nanoseconds,
        strategy_parse_p50_nanoseconds
    ] AS value
WHERE $__timeFilter(window_start)
  AND $__conditionalAll(server IN (${server:singlequote}), $server)
  AND $__conditionalAll(process IN (${process:singlequote}), $process)
  AND $__conditionalAll(concat(exchange, '/', underlying_type, '/', market_data_type) IN (${ring:singlequote}), $ring)
ORDER BY time, server, process, ring, metric

-- Latency selected percentile lines: provider phases, transport, internal and strategy_parse in
-- microseconds.
WITH
    ['p90', 'p99', 'p99.9', 'max'] AS percentile_names,
    indexOf(percentile_names, '${percentile}') AS percentile_index
SELECT
    window_start AS time,
    server,
    process,
    concat(exchange, '/', underlying_type, '/', market_data_type) AS ring,
    metric,
    value / 1000.0 AS microseconds
FROM Celestia.latency_reports FINAL
ARRAY JOIN
    ['provider', 'provider_wait', 'provider_decode', 'provider_parse', 'provider_queue', 'transport', 'internal', 'strategy_parse'] AS metric,
    [
        tupleElement((provider_p90_nanoseconds, provider_p99_nanoseconds, provider_p999_nanoseconds, provider_max_nanoseconds), percentile_index),
        tupleElement((provider_wait_p90_nanoseconds, provider_wait_p99_nanoseconds, provider_wait_p999_nanoseconds, provider_wait_max_nanoseconds), percentile_index),
        tupleElement((provider_decode_p90_nanoseconds, provider_decode_p99_nanoseconds, provider_decode_p999_nanoseconds, provider_decode_max_nanoseconds), percentile_index),
        tupleElement((provider_parse_p90_nanoseconds, provider_parse_p99_nanoseconds, provider_parse_p999_nanoseconds, provider_parse_max_nanoseconds), percentile_index),
        tupleElement((provider_queue_p90_nanoseconds, provider_queue_p99_nanoseconds, provider_queue_p999_nanoseconds, provider_queue_max_nanoseconds), percentile_index),
        tupleElement((transport_p90_nanoseconds, transport_p99_nanoseconds, transport_p999_nanoseconds, transport_max_nanoseconds), percentile_index),
        tupleElement((internal_p90_nanoseconds, internal_p99_nanoseconds, internal_p999_nanoseconds, internal_max_nanoseconds), percentile_index),
        tupleElement((strategy_parse_p90_nanoseconds, strategy_parse_p99_nanoseconds, strategy_parse_p999_nanoseconds, strategy_parse_max_nanoseconds), percentile_index)
    ] AS value
WHERE $__timeFilter(window_start)
  AND $__conditionalAll(server IN (${server:singlequote}), $server)
  AND $__conditionalAll(process IN (${process:singlequote}), $process)
  AND $__conditionalAll(concat(exchange, '/', underlying_type, '/', market_data_type) IN (${ring:singlequote}), $ring)
ORDER BY time, server, process, ring, metric

-- Latency selected percentile shares: the provider phases, transport and strategy parse for the
-- percentile chosen in the dashboard variable, normalized by their own sum. Percentiles are not
-- additive, so use the shares only for their relative sizes, not to reconcile with internal.
WITH
    ['p90', 'p99', 'p99.9', 'max'] AS percentile_names,
    indexOf(percentile_names, '${percentile}') AS percentile_index,
    tupleElement((provider_wait_p90_nanoseconds, provider_wait_p99_nanoseconds, provider_wait_p999_nanoseconds, provider_wait_max_nanoseconds), percentile_index) AS provider_wait_value,
    tupleElement((provider_decode_p90_nanoseconds, provider_decode_p99_nanoseconds, provider_decode_p999_nanoseconds, provider_decode_max_nanoseconds), percentile_index) AS provider_decode_value,
    tupleElement((provider_parse_p90_nanoseconds, provider_parse_p99_nanoseconds, provider_parse_p999_nanoseconds, provider_parse_max_nanoseconds), percentile_index) AS provider_parse_value,
    tupleElement((provider_queue_p90_nanoseconds, provider_queue_p99_nanoseconds, provider_queue_p999_nanoseconds, provider_queue_max_nanoseconds), percentile_index) AS provider_queue_value,
    tupleElement((transport_p90_nanoseconds, transport_p99_nanoseconds, transport_p999_nanoseconds, transport_max_nanoseconds), percentile_index) AS transport_value,
    tupleElement((strategy_parse_p90_nanoseconds, strategy_parse_p99_nanoseconds, strategy_parse_p999_nanoseconds, strategy_parse_max_nanoseconds), percentile_index) AS strategy_parse_value
SELECT
    window_start AS time,
    server,
    process,
    concat(exchange, '/', underlying_type, '/', market_data_type) AS ring,
    concat(metric, ' share') AS metric,
    value * 100.0 / nullIf(
        provider_wait_value + provider_decode_value + provider_parse_value
            + provider_queue_value + transport_value + strategy_parse_value,
        0
    ) AS percent
FROM Celestia.latency_reports FINAL
ARRAY JOIN
    ['provider_wait', 'provider_decode', 'provider_parse', 'provider_queue', 'transport', 'strategy_parse'] AS metric,
    [provider_wait_value, provider_decode_value, provider_parse_value, provider_queue_value, transport_value, strategy_parse_value] AS value
WHERE $__timeFilter(window_start)
  AND $__conditionalAll(server IN (${server:singlequote}), $server)
  AND $__conditionalAll(process IN (${process:singlequote}), $process)
  AND $__conditionalAll(concat(exchange, '/', underlying_type, '/', market_data_type) IN (${ring:singlequote}), $ring)
ORDER BY time, server, process, ring, metric

-- Latency network percentiles (BBO only).
SELECT
    window_start AS time,
    server,
    process,
    concat(exchange, '/', underlying_type, '/', market_data_type) AS ring,
    percentile,
    value / 1000.0 AS microseconds
FROM
(
    SELECT *
    FROM Celestia.latency_reports FINAL
    WHERE $__timeFilter(window_start)
      AND $__conditionalAll(server IN (${server:singlequote}), $server)
      AND $__conditionalAll(process IN (${process:singlequote}), $process)
      AND $__conditionalAll(concat(exchange, '/', underlying_type, '/', market_data_type) IN (${ring:singlequote}), $ring)
      AND network_max_nanoseconds IS NOT NULL
)
ARRAY JOIN
    ['p50', 'p90', 'p99', 'p99.9', 'max'] AS percentile,
    [network_p50_nanoseconds, network_p90_nanoseconds, network_p99_nanoseconds, network_p999_nanoseconds, network_max_nanoseconds] AS value
ORDER BY time, server, process, ring, percentile

-- Messages per window for the selected ring.
SELECT
    window_start AS time,
    server,
    process,
    concat(exchange, '/', underlying_type, '/', market_data_type) AS ring,
    sample_count
FROM Celestia.latency_reports FINAL
WHERE $__timeFilter(window_start)
  AND $__conditionalAll(server IN (${server:singlequote}), $server)
  AND $__conditionalAll(process IN (${process:singlequote}), $process)
  AND $__conditionalAll(concat(exchange, '/', underlying_type, '/', market_data_type) IN (${ring:singlequote}), $ring)
ORDER BY time, server, process, ring

-- CPU steal percent of the host during each window (the number `top` shows as `%st`), so a high
-- latency can be read against the hypervisor rather than the code. It is window-wide, not per
-- ring.
SELECT
    window_start AS time,
    server,
    process,
    any(steal_percent) AS steal_percent
FROM Celestia.latency_reports FINAL
WHERE $__timeFilter(window_start)
  AND $__conditionalAll(server IN (${server:singlequote}), $server)
  AND $__conditionalAll(process IN (${process:singlequote}), $process)
  AND $__conditionalAll(concat(exchange, '/', underlying_type, '/', market_data_type) IN (${ring:singlequote}), $ring)
GROUP BY time, server, process
ORDER BY time, server, process
