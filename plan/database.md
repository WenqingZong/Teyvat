# 数据库计划

状态：部分实现。ClickHouse 已在 RedmiBook 上手动安装（见 [`deploy/clickhouse/clickhouse.md`](../deploy/clickhouse/clickhouse.md)），Phanes 的 Celestia 进程指标和策略延迟报告入库代码已实现、表结构在 [`deploy/clickhouse/schema.sql`](../deploy/clickhouse/schema.sql)，Grafana 已手动部署（见 [`deploy/grafana/README.md`](../deploy/grafana/README.md)）。研究行情采集已实现为生产机上的 market_data_recorder，见 [`architecture/market_data_recorder.md`](../architecture/market_data_recorder.md)，表结构在 [`deploy/clickhouse/market_data_schema.sql`](../deploy/clickhouse/market_data_schema.sql)。其余数据仍是规划。标 **【待定】** 的条目需要确认后再动手。

## 1. 数据范围（最终存在 RedmiBook）

| # | 数据 | 来源 | 规模 | 容量上限 |
|---|---|---|---|---|
| 1 | 各服务器进程监控：CPU、内存、线程、网络（进程口径） | Celestia，10 秒一次 | 每进程少量行 | 10 GB |
| 2 | Osaka 业务延迟数据：名字 + 数值，名字统一规划 | Osaka Celestia | 每秒十几个点 | 50 GB |
| 3 | Osaka 交易记录 | Osaka 业务程序 | 很小（小时–天级别持仓） | 不设 |
| 4 | 研究行情：K 线和每根 K 线收盘后连续 10 秒的前 10 档 orderbook；生产机采集后手工同步到 RedmiBook | market_data_recorder | 待实测校准 | 300 GB |
| 5 | 各机器策略的延迟报告：每个窗口按 ring 的分位数（provider 及其 wait/decode/parse/queue、transport、internal、strategy_parse、network）和窗口级 steal | Celestia | 每策略每窗口每 ring 一行 | 每年几十 MB |

容量由人工监控，超限前扩容硬盘或上 NAS；程序不自动删除数据。

## 2. 选型

**ClickHouse 单实例**存全部数据，只监听 `127.0.0.1`，systemd 管理，由 `deploy/` 安装和卸载；Rust 端经 `irminsul` 使用官方 `clickhouse` crate。**Grafana** 用官方 ClickHouse 插件，跨周期对比用面板的 Time shift，只监听 `127.0.0.1`，手动部署，见 [`deploy/grafana/README.md`](../deploy/grafana/README.md)。

## 3. 表设计

按**月**分区（`PARTITION BY toYYYYMM(timestamp)`）就够：数据量很小，按天反而产生大量小分区。列编码：时间戳、id 用 `DoubleDelta`/`Delta`，浮点用 `Gorilla`，统一叠加 `ZSTD`。

| 数据 | 表结构 | 引擎 / 排序键 |
|---|---|---|
| 1 | `process_samples`（每个样本一行）和 `thread_samples`（每个线程一行）；时间戳、`server`、`process`、`sequence`、`sample_index`；内存存 bytes | `ReplacingMergeTree(received_at)`，`ORDER BY (server, process, timestamp, sequence, sample_index[, thread_id])`，补发按 `sequence` 去重 |
| 2 | 窄表 `(timestamp, name, value)`；延迟分位数用 `quantileTDigest` | `ReplacingMergeTree`，`ORDER BY (name, timestamp)`，补发的重复点按排序键去重 |
| 3 | 成交流水 | `ReplacingMergeTree`，按 (交易所, 成交 id) 去重 |
| 4 | 研究行情的 K 线和 orderbook 表已实现，表结构见 `deploy/clickhouse/market_data_schema.sql`，不再在这里重复 | — |
| 4 | 缺口表：记录采集断线区间（尚未实现） | `MergeTree`，`ORDER BY (symbol, start)` |
| 5 | `latency_reports`：每个窗口每个有样本的 ring 一行；窗口起止、`received_at`、`server`、`process`、`commit_hash`、`exchange`/`underlying_type`/`market_data_type`、`sample_count`、provider 及其 wait/decode/parse/queue、transport、internal、strategy_parse、network 各自的 p50/p90/p99/p99.9/max（纳秒；network 是 `Nullable`）、`negative_network_sample_count`、`steal_percent`；不存原始消息 | `ReplacingMergeTree(received_at)`，`ORDER BY (server, process, window_start, exchange, underlying_type, market_data_type)`，补发按窗口和 ring 去重 |

不设 TTL；容量人工监控，和开头的约定一致。

## 4. 回测（跑实盘 Rust 代码，只把数据源从交易所 websocket 换成 ClickHouse）

每个币种一条按时间排序的读取流，Rust 端多路归并成全局时间序后喂给策略。回放时读缺口表，缺口区间要显式通知策略，不能当作无成交。

## 5. 行情采集

已实现：生产机上的 market_data_recorder 经 market_data_provider 采集，见 [`architecture/market_data_recorder.md`](../architecture/market_data_recorder.md)。断线区间的缺口表尚未实现。

## 6. 8 GB 内存调优

限制 `max_server_memory_usage_to_ram_ratio`、`mark_cache_size`、`uncompressed_cache_size`，调小后台合并线程池；关闭 `query_log`、`trace_log`、`metric_log` 等系统日志表，或给它们加短 TTL。

## 7. 待定问题

| # | 问题 | 推荐 |
|---|---|---|
| D-Q1 | 交易记录只存追加的成交流水，还是还要存订单状态变化、持仓、对账？ | 只存成交流水，状态由查询推导；若需要事务，这部分改用 SQLite |
