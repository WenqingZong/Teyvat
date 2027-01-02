# 行情数据采集器 market_data_recorder

把行情服务发布给策略的真实行情保存到 ClickHouse，供本地回测。它是一个只读行情消费者：通过行情服务的 HTTP API 订阅 topic，从共享内存 ring 读取 `MarketData`，不持有交易密钥，也不连接任何交易所私有流或下单接口；当前只收集 K 线和 orderbook，交易所由配置里的 `topics` 决定。K 线历史不由 ring 回放，而是启动时通过 `/k_line_history` 单独拉取。二进制是 `src/bin/market_data_recorder.rs`，共用代码在 `crates/morax`。它通过 `morax::launch::run_consumer` 运行：framework 负责订阅、控制 API、主循环、进程监控、Celestia 上报和信号优雅退出；ClickHouse writer 和 K 线历史拉取也使用 framework 的 runtime。

部署在采集主机上，与 ClickHouse 同机；由人定期把数据同步到其他机器，并在采集主机上删除已同步的部分。同步和删除不写进代码。

## 收集什么

- **K 线**：实时流发布的每一条 `Kline`，以及启动时通过 `/k_line_history` 拉取的已收盘 K 线历史。消费者在 `on_start`（reader 已打开、进入轮询前）立即发起 `/k_line_history` 请求，并在 `on_idle` 与 `on_market_data` 中接收返回结果；实时 K 线到达时先打开 orderbook 窗口，历史尚未返回时把实时 K 线缓存起来，历史返回后按 `open_time` 合并去重再交给 writer，历史条目不会打开 orderbook 窗口。历史返回后才到达、且已经包含在历史里的实时 K 线会再次写入，由 `klines` 表的 `ReplacingMergeTree` 按 `open_time` 收敛。行情服务目前只发布已收盘的 5 分钟 K 线，所以一个 instrument 每 5 分钟一条。
- **orderbook**：只保存在**实时 K 线收盘后的 10 秒内**的 `OrderBook`，时间区间是交易所时间的 `[close_time, close_time + 10s)`。窗口从该 K 线收盘时间开始，由每一条实时 K 线打开；`/k_line_history` 拉取的历史 K 线没有实时 orderbook，不会打开窗口。orderbook 没有交易所时间（例如某些初始 REST 快照）时不保存，因为无法判断它是否落在窗口内。
- 不在窗口内的 orderbook 在内存里直接丢弃；in-flight 的 `BBO`、`Trade` 等类型也不会被订阅。

窗口判断和表里的时间都使用交易所时间（K 线的 `close_time`、orderbook 的 `exchange_time_nanoseconds`），不用本机接收时间。

## 配置

- 服务的 `strategy.toml`：和 latency_analyzer 共用 `crates/morax` 的 `StrategyConfig`，包含 `strategy_name`、`provider_address`、`http_port`（本地控制 API）、`demo`、`topics`、`celestia_report_interval_seconds`、`[celestia_client]` 和可选的 `[affinity]`（省略为 `low_speed` 模式，配置为 `high_speed` 模式，须与 provider 一致；作为只读消费者，禁止配置 `[gnosis_client]` 和 `affinity.execution`）。加载时拒绝 `K_LINE`、`ORDER_BOOK` 之外的 topic，避免订阅不收集的数据。
- ClickHouse 连接单独放在一个 TOML 文件里（`url`、`database`、`user`、`password`，即 `irminsul::IrminsulConfig`），经命令行 `--irminsul-config <文件>` 传入；文件同样要求 chmod 600，解析错误不引用原文。`--config` 默认是 `strategy.toml`。
- 不论 release 还是 debug 构建，都把进程监控（CPU、内存、线程、TCP）经 Celestia 上报给 Phanes。recorder 不做延迟统计，也不发送延迟报告。

## 写入

框架主循环轮询 ring，`RecorderConsumer`（持有 `Recorder`）筛选消息并构造行，通过无界 channel 交给 framework runtime 上的 writer。writer 每 1 秒把攒下的 K 线行和 orderbook 行分别用一次 `IrminsulClient::insert` 写入；运行期间失败时保留该批，按指数退避重试。ClickHouse 暂时不可用时，行留在内存里等待，主循环继续读 ring。配置里 K 线和 orderbook 的数据量都很小，1 秒一批足够。收到 SIGINT/SIGTERM 时进程 flush 日志并退出，内存中尚未写入或正在重试的行会丢失（writer 任务随 runtime 一起结束）。

行类型和表列一一对应：

- `klines`：`exchange`、`base`、`quote`、`underlying_type`、`open_time`、`close_time`、OHLC、base/quote volume。没有交易所时间和接收时间；`open_time` 是去重键，`ReplacingMergeTree` 消除 recorder 重启后重新拉取历史产生的重复行。
- `order_books`：`exchange`、`base`、`quote`、`underlying_type`、`exchange_time`、`sequence`、买卖各十档的价格和数量数组。没有窗口字段和接收时间；回测时用 `klines.close_time <= order_books.exchange_time < klines.close_time + 10s` 还原它属于哪条 K 线。
- 时间列是 `DateTime64(9, 'UTC')`，Rust 侧用纳秒 `i64` 写入；价格和数量是 `Decimal128(12)`，Rust 侧把 `rust_decimal::Decimal` 按 12 位小数缩放成 `i128`。Binance 的 tick/step 最多 8 位小数，12 位给其他交易所留余量，同时整数部分仍足够大。
- 两张表按月中的**天**分区（`toYYYYMMDD`），不设 TTL。手工同步某一天的数据后，在采集主机上直接 `DROP PARTITION`；表结构在 `deploy/clickhouse/market_data_schema.sql`，表级的 `fsync_after_insert = 1` 和现有 Celestia 表一致。

## 代码分布

- `crates/morax`：`StrategyConfig`、`ProviderSession`（订阅、租约、resubscribe）、`KlineHistoryClient`（批量拉取 K 线历史）、订单状态机与在途请求管理、`Strategy` trait。真实策略和 latency_analyzer 共用这个 crate；latency_analyzer 不调用 `KlineHistoryClient`。
- `src/bin/market_data_recorder.rs`：`Recorder` 状态机（每个 instrument 一个窗口和 K 线历史/实时合并）、行转换、writer 和配置加载；单元测试覆盖窗口边界、历史不打开窗口、历史和实时去重合并和整行转换。
- `src/bin/latency_analyzer.rs`：延迟统计和 steal 采样直接内联在 binary 里；不再是单独的 crate。
- `deploy/market_data_recorder/`：systemd unit、部署脚本、两个 strategy 配置模板和一个 irminsul 配置模板；表结构在 `deploy/clickhouse/market_data_schema.sql`。

启动方式：

```bash
chmod 600 strategy.toml irminsul.toml
cargo run --release --bin market_data_recorder -- --config strategy.toml --irminsul-config irminsul.toml
```

## 手工同步约定

表按天分区且不保留接收时间，所以采集主机上的操作就是按天把 K 线和 orderbook 两个表的完整分区同步走，再对两张表执行对应的 `DROP PARTITION`。recorder 重启后重新拉取的最近历史 K 线可能与已同步的数据重叠，同步时由手工去重；当前版本不提供同步脚本。
