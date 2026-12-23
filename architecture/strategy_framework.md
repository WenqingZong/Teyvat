# 策略执行框架 strategy framework

本阶段实现的是策略进程的脚手架：主线程消费共享内存行情，非热路径 runtime 订阅行情服务并驱动交易所连接器，订单和仓位更新经有界队列回到主线程。交易所连接器、OrderManager 和 PositionManager 目前都是占位实现，尚未连接真实交易所，也不维护订单或仓位状态。

## 代码分布

- `crates/strategy/src/framework.rs`：`run` 创建非热路径 runtime、订阅行情服务、按交易所创建连接器，并在调用线程上运行主循环。
- `crates/strategy/src/connector.rs`：`ExchangeConnector` 接口、`ExchangeUpdate` 和连接器运行循环；这里不包含任何交易所专属代码。
- `crates/strategy/src/exchanges/`：各家交易所的连接器实现；`binance.rs` 和 `okx.rs` 目前都是 dummy，`mod.rs` 把交易所映射到具体连接器。具体连接器依赖 `connector.rs` 的接口，所以这个映射留在具体类型旁边，`connector.rs` 不依赖任何交易所。
- `crates/strategy/src/order_manager.rs`：`OrderManager` 占位状态和它接收的 `OrderUpdate`。
- `crates/strategy/src/position_manager.rs`：`PositionManager` 占位状态和它接收的 `PositionUpdate`。
- `src/bin/strategy_scaffold.rs`：开发用脚手架二进制，加载 `strategy.toml`，订阅行情并打印每个 topic 的第一条行情。

`Strategy` trait 仍是 `crates/strategy/src/strategy.rs` 的 `on_market_data`。策略目前只能通过它收到行情；下单和读取订单/仓位的接口尚未接入。

## 启动和线程

`framework::run` 在调用线程上运行，先应用配置里的 CPU 亲和性，再创建一个只有一个 worker、名为 `non-hot-path` 的多线程 tokio runtime。它用 `ProviderSession` 向行情服务订阅配置里的全部 topic，启动 `/resubscribe` 后台任务，打开共享内存 ring，然后才进入主循环。如果配置了 `[affinity]` 的 `poller`，主线程在进入循环前绑定到那个 CPU；非热路径任务在 housekeeping CPU 上。

非热路径 runtime 还拥有连接器任务。连接器按配置中出现的交易所创建，不接收 instrument 列表：下单、订单更新和仓位更新的私有 WebSocket 都是账户级的，不按 instrument 订阅。配置里的 `topics` 仍由 `ProviderSession` 按完整 topic 订阅行情，并决定哪些交易所需要连接器。

主循环每轮先非阻塞检查一次队列，最多取出一个订单或仓位更新交给对应的占位管理器，再调用 `MarketDataReader::poll`，把行情交给策略的 `on_market_data`。行情和交易所更新之间没有全局顺序；先处理更新只是为了让策略在下一批行情决策前用上已知状态。`run` 没有正常退出路径，`MarketDataReader` 返回错误时向上返回；非热路径任务随 runtime 一起销毁。

连接器到主线程只有一个有界 `tokio::sync::mpsc` 队列，订单和仓位更新都通过 `ExchangeUpdate` 进入，主线程按变体分给对应的管理器。队列满时连接器任务等待，不丢更新。当前实现没有单独的订单队列和仓位最新值通道；这属于后续管理器实现的范围。

## 交易所连接器

`ExchangeConnector` 把一家交易所的私有 WebSocket 会话封装起来：

- `connect`：建立下单连接和账户级的订单/仓位更新连接，完成认证和账户级订阅；
- `next_update`：等待下一条归一化更新；没有更新就继续等待，只有连接失败才返回错误。

`run_connector` 调用连接并持续转发 `ExchangeUpdate`，不把“暂时没有更新”当作连接结束。连接器自己的端点、签名、订阅消息和消息解析都由具体交易所实现；框架不解释交易所帧。

当前 `binance.rs` 和 `okx.rs` 里的 dummy 连接器记录下单、订单/仓位更新两条私有 WebSocket 端点的连接日志，然后一直等待更新；它不打开真实 socket，任务不会自行结束。真实连接器的实现会把这里替换掉。当前 dummy 在非热路径 runtime 上模拟整组私有连接；真实实现里下单连接由主线程独占，按 [`plan/strategy_execution.md`](../plan/strategy_execution.md) 拆分。共享的 WebSocket 连接、心跳、关闭和重连层也仍在该计划中。

## 订单和仓位占位

`OrderUpdate` 带 instrument、client order id、可选的交易所 order id 和现有状态机的 `ExchangeReport`；`PositionUpdate` 分为带符号数量的永续仓位和币种余额。它们只够让路由和接口跑通。

`OrderManager` 和 `PositionManager` 是空 struct，`new` 只打日志，`on_order_update` 和 `on_position_update` 只打印收到的更新。它们不保存状态、不下单，也不做订单或仓位恢复。现有 `Order` 状态机和 `InflightRequestManager` 仍在 `crates/strategy`，尚未接入这里。

## 配置和路由

配置仍使用现有的 `strategy.toml`。`topics` 决定行情服务的订阅，以及需要为哪些交易所创建私有连接器；instrument 列表不传给连接器，因为私有连接不按 instrument 订阅。`demo` 传给连接器，`strategy_name` 用于行情订阅。当前实现按一个策略绑定每个交易所的一个账户处理，不发送账户字段。

## 测试

单元测试覆盖：

- 配置里的 topic 决定需要哪些交易所的连接器；
- 连接器连接后把更新转发给主线程队列；
- 两个 dummy 连接器连接后保持等待，不自行结束。

## 当前边界

- 没有真实的交易所 WebSocket 连接、认证和订阅；连接器全部是 dummy。
- OrderManager/PositionManager 没有状态、订单命令或恢复逻辑。
- 共享 WebSocket 层尚未从行情服务抽到 layline。
- 策略目前只能在 `on_market_data` 中收到行情，不能提交订单或显式读取仓位。
- `strategy_scaffold` 只初始化日志并运行框架，没有 Celestia 上报、进程监控、panic hook 或信号退出；现有的 `latency_analyzer` 和 `market_data_recorder` 仍使用各自的启动流程，尚未迁移到这个框架。
