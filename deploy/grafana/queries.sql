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
