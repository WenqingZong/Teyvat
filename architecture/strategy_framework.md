# 策略执行框架 strategy framework

本阶段实现的是两类进程的共享执行框架：**只读行情消费者**（`latency_analyzer`、`market_data_recorder`）与 **双热核交易策略**（`strategy_scaffold`、`random_strategy` 及后续实盘策略）。

框架把进程职责拆成两层，避免只读工具持有交易密钥或打开交易所私有连接；交易策略则采用 **Strategy Core（热核心 1）+ Execution Gateway Core（热核心 2）+ Housekeeping Runtime（慢速控制面）** 的三层线程架构，跨核全部通过缓存行隔离的无锁有界 SPSC 队列通信。所有 WebSocket 连接统一使用开启了 `TCP_NODELAY` 的 `leyline::websocket`，下单应答和私有流事件暂以日志输出代替解析。

## 代码分布

- `crates/morax/src/spsc.rs`：单生产者单消费者（SPSC）有界无锁环形队列，`write_index` 与 `read_index` 按 64 字节缓存行隔离；未绑核环境下支持可选的 `Notify` 按需唤醒，绑核忙轮询时仅做单次 L1 原子读取。
- `crates/morax/src/protocol.rs`：热核心 1 与热核心 2 之间的交易所无关协议。包含定长栈分配的 `ExchangeSymbol`（32 字节，`Copy`）、`VenueMarketKey`（`Exchange + UnderlyingType`）、零堆指针的 `OrderCommand`（`Place` / `Cancel`，`Copy`）以及单队列因果保序的 `ExecutionEvent`（`OrderEntryStatusChanged`、`CommandSent`、`CommandNotSent`、`Order(OrderUpdate)`、`Position(PositionUpdate)`）。
- `crates/morax/src/order_rate_limit.rs`：运行在热核心 1 的交易所无关多窗口发单限速器（`BucketCost`、`MarketOrderRateLimiter`、`OrderRateLimiters`），复用 `leyline::rate_limit::FixedWindow`；按 `(Exchange, UnderlyingType)` 与 `RequestKind` 原子检查并扣减多个固定窗口桶（先全量 `check_at` 再统一 `try_acquire_mut_at`，零锁、无部分扣减泄漏，多桶同满时取最晚重置时刻作为 `retry_after: Instant`）。
- `crates/morax/src/order_manager.rs`：运行在热核心 1 的纯内存 `OrderManager`。不碰任何网络 I/O 或 Tokio 原语；在核心 1 同步执行字段预检查、`InstrumentRule`（价格步长、数量步长、最小数量、最小名义金额）校验、SPSC 队列余量校验与交易所发单限速校验，维护在途订单表与 `InflightRequestManager`，向核心 2 的 SPSC 队列写入 `OrderCommand`，并处理核心 2 回传的事件（含 `CommandNotSent` 的无损本地回滚与终态订单自动清理）。
- `crates/morax/src/position_manager.rs`：运行在热核心 1 的 `PositionManager`，保存各品种最新永续持仓与现货余额。
- `crates/morax/src/strategy_trait.rs`：只读消费者的 `MarketDataConsumer` trait（`on_start`、`on_market_data`、`on_idle`），以及交易策略的 `ExecutionContext` 和 `Strategy` trait（`on_start`、`on_market_data`、`on_order_event`、`on_position_update`、`on_idle`）。
- `crates/morax/src/poller_hot_core.rs`：Core 1 的 Sans-I/O 状态驱动内核 `ConsumerCore` 与 `TradingCore`。依赖抽象的 `MarketDataSource` 和 `Clock`，可在纯内存单测中按单步 `poll_once` 或 `run_until` 确定性验证全部时序。`high_speed` 模式稳态零系统调用全速自旋；`low_speed` 模式在排空全部 ring 和 SPSC 队列后休眠 `LOW_SPEED_POLL_INTERVAL`（10 ms），且每次排空后都触发 `on_idle`、每轮都检查退出标志。
- `crates/morax/src/exchanges/`：热核心 2 的执行网关（`mod.rs` 的 `spawn_execution_worker`/`run_execution_worker`）及各交易所实现。`binance/` 下基于 `leyline::websocket::WebSocketConnection` 统一实现下单会话（`order_entry.rs`）、无 `BTreeMap` / 无 JSON AST 的固定字母序签名编码器（`signing.rs`，严格先发包、后记脱敏日志）、`listenKey` 管理（`listen_key.rs`）和按实际订阅的 `UnderlyingType` 精确启动的私有流（`user_data.rs`）；`okx/mod.rs` 目前是占位实现。
- `crates/morax/src/launch.rs`：薄层进程装配与生命周期管理。包含全局 panic hook 日志刷盘守卫 `install_panic_hook`、`StrategyNonHotPathRuntime`、`run_consumer` 与 `run_trading`。
- `crates/morax/src/server.rs`：本地回环控制 API（`GET /info` 含 `speed_mode` 和 `version`，以及 `GET /connected_apis`），JSON 响应体经 `leyline::utils::json_response` 转成 `serde_json::Value` 后输出，key 在每一层都按字节序递归排序。只读消费者的 `/connected_apis` 返回空表；交易策略按配置的交易所返回实际使用的端点。

## 三层线程模型与启动流程

`StrategyNonHotPathRuntime::start` 先校验并应用配置里的 `housekeeping` CPU 亲和性，创建单 worker 的 `non-hot-path` Tokio runtime，启动进程监控与 Celestia reporter。收到 `SIGINT`/`SIGTERM` 时 reporter 先通知 Phanes 再翻转 `shutdown_flag: Arc<AtomicBool>`，驱动热核心优雅退出并刷盘日志，不再从后台线程强行调用 `std::process::exit(0)`。

### 1. 只读行情消费者（`launch::run_consumer`）

`latency_analyzer` 和 `market_data_recorder` 使用 `run_consumer`：

- 启动时通过 `StrategyConfig::validate_for_read_only_consumer` 强制校验配置中**不含** `[gnosis_client]` 且**不含** `affinity.execution`，确保只读工具绝不持有交易密钥、不启动 Core 2、不打开任何交易所私有连接。
- 在 `non-hot-path` runtime 上启动控制 API、完成 `ProviderSession::subscribe`（携带 `speed_mode` 校验）与后台 `/resubscribe`，以当前 `speed_mode` 打开 `MarketDataReader`。
- `high_speed` 模式（配置了 `[affinity]`，其中 `poller` 必填）将主线程绑到 `poller` 物理核并全速忙轮询；`low_speed` 模式（省略 `[affinity]`）不绑核，排空 ring 后每 10 ms 休眠一次。

### 2. 交易策略（`launch::run_trading`）

交易策略使用 `run_trading`，通过 `StrategyConfig::validate_for_trading` 强制校验配置含 `[gnosis_client]`，且在 `high_speed` 模式下同时必填 `affinity.poller` 与 `affinity.execution`：

- **Core 1（调用主线程，`poller`）**：不运行 Tokio runtime，持有 `Strategy`（`&mut self` 保存策略私有状态，如盘口缓存或信号）、`OrderManager` 和 `PositionManager`。每轮先非阻塞检查规则变更 SPSC 队列（后台仅在 `InstrumentRules` 实际变化时推送），再批量排空 Core 2 发回的 `ExecutionEvent` SPSC 队列——**框架先同步 `OrderManager` 和 `PositionManager` 本地状态，再触发策略的 `on_order_event` / `on_position_update` 通知回调**——随后轮询 `MarketDataReader` 触发 `on_market_data`。`high_speed` 模式下绑核零系统调用忙轮询并按分频触发 `on_idle`；`low_speed` 模式下不绑核，排空所有队列和 ring 后触发 `on_idle` 并休眠 10 ms。
- **Core 2（`execution` 线程）**：运行独立的 `current_thread` Tokio runtime，按配置 `topics` 中实际出现的 `(Exchange, UnderlyingType)` 启动 Binance 的 `OrderEntry` 下单连接和 `UserDataStream` 私有流；OKX 目前只启动占位流（只跑永续时绝不连接现货私有流，反之亦然；启动期失败均按指数退避自动重试）。Binance 的交易 key 获取和 `listenKey` 创建/续期也在这个线程上执行。
  - `high_speed` 模式：线程绑到必填的 `affinity.execution` 并开启 `event_interval = 1` 常驻忙轮询 SPSC 命令队列与 socket I/O，消除跨核休眠唤醒延迟；
  - `low_speed` 模式：不绑核，空闲时挂起在 `Notify` 门铃和 `epoll` 上，Core 1 入队时按需原子唤醒，与 Core 1 共享宿主机可用 vCPU、不空转烧核。
- **慢速控制面（`non-hot-path` housekeeping runtime）**：承担 WebSocket 主机名解析（经 `TungsteniteClient::with_background_runtime` 卸载）、行情 `/subscribe` 与 `/resubscribe`、本地 HTTP 控制 API、进程监控及 Celestia 上报，绝不阻塞热核心 1 或热核心 2 上的其他活跃连接。

## 双核下单与断连语义

策略在热核心 1 的任意回调中通过 `context.order_manager` 调用 `place`、`cancel`、`amend`，使用栈分配 `Copy` 的 `ClientOrderId`（如由纳秒时间戳直接格式化）：

1. **核心 1 同步预检查**：按严格顺序依次校验订单初始字段、重复 `ClientOrderId`、`InstrumentRule`（tick size、lot size、最小数量、最小名义金额）、目标 `(Exchange, UnderlyingType)` 下单通道就绪状态位、SPSC 命令队列余量（`is_full`），最后再执行进程内交易所发单限速（复用 `leyline::rate_limit::FixedWindow` 95% 安全容量）。任一不满足立即在本地返回 `Err(OrderCommandError)`，不产生任何残留订单或请求记录，且非限速失败不消耗限速配额；触发限速时返回 `PreCheck*RejectionReason::RateLimitExceeds { retry_after: Instant }` 交由策略决策。市场就绪时断言该市场已配置限速器，防止新增交易所遗漏限速。Binance 现货配置 `ORDERS`（100/10s）与 `REQUEST_WEIGHT`（6000/1m），`place`/`amend` 计双桶、`cancel` 仅计 `REQUEST_WEIGHT`；Binance USDⓈ-M 永续配置 `ORDERS`（300/10s 与 1200/1m）与 `REQUEST_WEIGHT`（2400/1m），`place` 仅计两档 `ORDERS`、`cancel` 仅计 `REQUEST_WEIGHT`、`amend` 计三桶，确保撤单不被下单额度阻塞。
2. **入队与发送确认**：预检查通过后写入 `Order.waiting_*`、在 `InflightRequestManager` 记为 `PendingSent`，并将定长 `OrderCommand` 推入 `Core 1 -> Core 2` SPSC 队列，同步返回 `Ok(RequestId)`。核心 2 成功将签名帧刷入 WebSocket 后发回 `ExecutionEvent::CommandSent`，将请求推进到 `PendingAck`；脱敏请求日志严格在 `send_text` 完成后才输出。
3. **未上链安全回滚 vs 途中未知断连**：
   - 若命令到达核心 2 时该市场连接已断开（或在指数退避重连期间收到残留命令），核心 2 确认**零字节写入 socket**，立即回传 `ExecutionEvent::CommandNotSent`。核心 1 收到后安全作废在途请求：`Place` 单直接移除并以 `OrderEventKind::CommandNotSent` 通知策略；`Cancel`/`Amend` 单清除对应的 `waiting_*`，使策略在重连后可以继续操作，不会锁死在途单。
   - 若核心 2 在 `send_text` 写入途中报错，字节可能已进入内核发往交易所，核心 2 回传 `CommandSent` + `OrderEntryStatusChanged { ready: false }`，请求保持在 `PendingAck` 等待后续回报流或查单对账恢复，绝不自动重发。

当前已实现的下单连接与私有流覆盖 Binance 现货和 USDⓈ-M 永续；下单应答/私有流解析、OKX 和初始仓位同步等未实现部分见 [`plan/strategy_execution.md`](../plan/strategy_execution.md) 与 [`plan/order_manager.md`](../plan/order_manager.md)。
