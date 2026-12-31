# 数据库计划

状态：ClickHouse 和 Grafana 已部署。Celestia 的进程指标/延迟报告表和 market_data_recorder 的 klines/order_books 表已经实现，表结构分别在 [`deploy/clickhouse/schema.sql`](../deploy/clickhouse/schema.sql) 和 [`deploy/clickhouse/market_data_schema.sql`](../deploy/clickhouse/market_data_schema.sql)；已实现部分见 [`architecture/phanes.md`](../architecture/phanes.md)、[`architecture/market_data_recorder.md`](../architecture/market_data_recorder.md)。本文只保留尚未实现的数据和表设计。标 **【待定】** 的条目需要确认后再动手。

## 1. 计划中的数据

| # | 数据 | 来源 | 规模 | 容量上限 |
|---|---|---|---|---|
| 1 | 业务延迟数据：名字 + 数值，名字统一规划 | Celestia 内部数据 API | 每秒十几个点 | 50 GB |
| 2 | 交易记录 | 交易策略 | 很小（小时–天级别持仓） | 不设 |
| 3 | 采集缺口：记录采集断线区间 | market_data_recorder | 很小 | 不设 |

容量由人工监控，超限前扩容硬盘或上 NAS；程序不自动删除数据。已实现表的清理约定见各服务的架构文档和 `deploy/clickhouse/`。

## 2. 计划中的表

| 数据 | 表结构 | 引擎 / 排序键 |
|---|---|---|
| 业务延迟 | 窄表 `(timestamp, name, value)`；延迟分位数用 `quantileTDigest` | `ReplacingMergeTree`，`ORDER BY (name, timestamp)`，补发的重复点按排序键去重 |
| 交易记录 | 成交流水 | `ReplacingMergeTree`，按 (交易所, 成交 id) 去重 |
| 缺口 | `(symbol, start, end)` 区间表 | `MergeTree`，`ORDER BY (symbol, start)` |

新表的分区按数据量选择：业务延迟按月（`toYYYYMM(timestamp)`）即可，缺口表和交易记录数据量小，按需选择。列编码：时间戳、id 用 `DoubleDelta`/`Delta`，浮点用 `Gorilla`，统一叠加 `ZSTD`。

## 3. 回测

跑实盘 Rust 代码，只把数据源从交易所 WebSocket 换成 ClickHouse。每个币种一条按时间排序的读取流，Rust 端多路归并成全局时间序后喂给策略。回放时读缺口表，缺口区间要显式通知策略，不能当作无成交。

## 4. ClickHouse 内存调优

限制 `max_server_memory_usage_to_ram_ratio`、`mark_cache_size`、`uncompressed_cache_size`，调小后台合并线程池；关闭 `query_log`、`trace_log`、`metric_log` 等系统日志表，或给它们加短 TTL。

## 5. 待定问题

| # | 问题 | 推荐 |
|---|---|---|
| D-Q1 | 交易记录只存追加的成交流水，还是还要存订单状态变化、持仓、对账？ | 只存成交流水，状态由查询推导；若需要事务，这部分改用 SQLite |
