# 策略执行框架 strategy framework

本阶段实现的是策略进程的脚手架：主线程消费共享内存行情，非热路径 runtime 订阅行情服务并驱动交易所连接器，订单和仓位更新经有界队列回到主线程。共享的异步 WebSocket 连接层在 layline，MDP 和策略共用。Binance 连接器已经实际建立并订阅现货和 USDⓈ-M 永续的 user data stream，但收到的消息暂时不解析；OKX 连接器仍是 dummy，OrderManager 和 PositionManager 仍是占位实现，下单连接尚未实现。

## 代码分布

- `crates/strategy/src/framework.rs`：`run` 创建非热路径 runtime、订阅行情服务、按交易所创建连接器，并在调用线程上运行主循环。
- `crates/strategy/src/server.rs`：策略自己的本地控制 API，只提供 `GET /info` 和 `GET /connected_apis`；绑定 `127.0.0.1:http_port`，运行在背景 runtime 上。
- `crates/strategy/src/connector.rs`：`ExchangeConnector` 接口、`ExchangeUpdate` 和连接器运行循环；这里不包含任何交易所专属代码。
- `crates/strategy/src/exchanges/`：各家交易所的连接器实现；`mod.rs` 把交易所映射到具体连接器。`binance/` 包含 Binance user data stream 的端点、签名、listenKey 和连接维护；`okx.rs` 目前是 dummy。具体连接器依赖 `connector.rs` 的接口，所以这个映射留在具体类型旁边，`connector.rs` 不依赖任何交易所。
- `crates/strategy/src/order_manager.rs`：`OrderManager` 占位状态和它接收的 `OrderUpdate`。
- `crates/strategy/src/position_manager.rs`：`PositionManager` 占位状态和它接收的 `PositionUpdate`。
- `crates/layline/src/websocket/`：MDP 和策略共用的异步 WebSocket client、连接状态机、心跳、Ping/Pong/Close、测试用 mock venue。交易所专属的握手、认证、订阅、请求和消息解析不在这里。
- `crates/layline/src/gnosis/client.rs`：MDP 和策略共用的 Phanes Gnosis HTTP 客户端；策略通过它取得 `BinanceApiKey`。
- `src/bin/strategy_scaffold.rs`：开发用脚手架二进制，加载 `strategy.toml`，订阅行情并打印每个 topic 的第一条行情。

`Strategy` trait 仍是 `crates/strategy/src/strategy.rs` 的 `on_market_data`。策略目前只能通过它收到行情；下单和读取订单/仓位的接口尚未接入。

## 启动和线程

`framework::run` 在调用线程上运行，先应用配置里的 CPU 亲和性，再创建一个只有一个 worker、名为 `non-hot-path` 的多线程 tokio runtime。它在 runtime 上启动控制 API，然后用 `ProviderSession` 向行情服务订阅配置里的全部 topic，启动 `/resubscribe` 后台任务，打开共享内存 ring，然后才进入主循环。如果配置了 `[affinity]` 的 `poller`，主线程在进入循环前绑定到那个 CPU；非热路径任务在 housekeeping CPU 上。

非热路径 runtime 还拥有连接器任务。连接器按配置中出现的交易所创建，不接收 instrument 列表：下单、订单更新和仓位更新的私有 WebSocket 都是账户级的，不按 instrument 订阅。配置里的 `topics` 仍由 `ProviderSession` 按完整 topic 订阅行情，并决定哪些交易所需要连接器。

主循环每轮先非阻塞检查一次队列，最多取出一个订单或仓位更新交给对应的占位管理器，再调用 `MarketDataReader::poll`，把行情交给策略的 `on_market_data`。行情和交易所更新之间没有全局顺序；先处理更新只是为了让策略在下一批行情决策前用上已知状态。`run` 没有正常退出路径，`MarketDataReader` 返回错误时向上返回；非热路径任务随 runtime 一起销毁。

连接器到主线程只有一个有界 `tokio::sync::mpsc` 队列，订单和仓位更新都通过 `ExchangeUpdate` 进入，主线程按变体分给对应的管理器。队列满时连接器任务等待，不丢更新。当前 Binance 收到的私有流消息尚未解析，因此还没有更新进入这个队列；这属于下一步解析工作。

## 交易所连接器

`ExchangeConnector` 把一家交易所的私有 WebSocket 会话封装起来：

- `connect`：建立账户级私有连接，完成认证和账户级订阅；
- `next_update`：等待下一条归一化更新；没有更新就继续等待，连接失败才返回错误。

`run_connector` 调用连接并持续转发 `ExchangeUpdate`，不把“暂时没有更新”当作连接结束。连接器自己的端点、签名、订阅消息和消息解析都由具体交易所实现；框架不解释交易所帧。

当前 Binance 连接器的 `connect` 先通过 `layline::gnosis::client::GnosisClient` 从 Phanes 取得 `BinanceApiKey`，然后：

- 现货：连接 Spot WebSocket API，发送 `userDataStream.subscribe.signature`，用 API secret 做 HMAC-SHA256 签名，等待带本请求 id 的 `status = 200` 应答；
- USDⓈ-M 永续：用 API key 调 REST `POST /fapi/v1/listenKey` 取 listenKey，连接 `private/ws/<listenKey>`，此后每 30 分钟用 `PUT /fapi/v1/listenKey` 续期。

连接建立后，两条流各有一个维护任务，在非热路径 runtime 上持续读取并丢弃收到的 Text/Binary 消息；连接断开时按指数退避重连，现货重连后重新订阅，永续重连时取新的 listenKey。两个任务都不解析事件，也还不把任何更新交给框架。Binance 连接器自己的 `next_update` 因此只等待，不返回更新。

连接尝试、握手成功、订阅成功、断开、重连尝试和重连成功都会记日志；现货订阅请求只打印 method 和 request id，API key、签名和 listenKey 不出现在日志里。心跳和 Pong 不逐条打印。

OKX 连接器仍是 dummy，`next_update` 持续等待，不打开 socket。当前没有连接在下单端点；下单连接由主线程独占，按 [`plan/strategy_execution.md`](../plan/strategy_execution.md) 尚未实现。

## 共享 WebSocket 层

`layline::websocket` 从 MDP 原有的 `exchanges/websocket/` 提取而来，MDP 现在也使用它。它包含：

- `WebSocketClient` trait、生产 `TungsteniteClient`、`Header` 和 `WebSocketTarget`；
- `WebSocketConnection`、`Heartbeat`、`Keepalive`、`ReceivedMessage`，负责 ping/pong、Close、心跳、超时、取消安全和重连所需的连接生命周期；
- `layline::websocket::testing` 的 mock venue，供 MDP 和策略测试共用。

每个 `TimestampedTcpStream` 都启用 `SO_TIMESTAMPING` 并在每次读取时记录内核和用户态接收时间；`ReceivedMessage` 总是带这些字段，MDP 用来算延迟，策略的私有流忽略它们。`WebSocketConnection` 不自己重连：它读失败时断开并返回错误，由交易所连接器带上自己的订阅或 listenKey 重新连接；Binance 的重连在 `exchanges/binance/user_data.rs`。MDP 的 `EndpointSet`、topic 订阅和恢复计划仍在 MDP 的 `exchanges/websocket/endpoint_set.rs`，没有进入共享层。

`Header` 的值和 `WebSocketTarget` 的 URL 都放在 `secrecy::SecretString` 里；`WebSocketTarget` 另外保存一个日志用 URL，启动日志、错误和关闭日志只使用日志 URL。Binance 永续流把 listenKey 放在实际 URL 的路径中，日志 URL 是 `.../private/ws/<redacted>`，listenKey 和 API key 都不出现在日志里。

## 订单和仓位占位

`OrderUpdate` 带 instrument、client order id、可选的交易所 order id 和现有状态机的 `ExchangeReport`；`PositionUpdate` 分为带符号数量的永续仓位和币种余额。它们只够让路由和接口跑通。

`OrderManager` 和 `PositionManager` 是空 struct，`new` 只打日志，`on_order_update` 和 `on_position_update` 只打印收到的更新。它们不保存状态、不下单，也不做订单或仓位恢复。现有 `Order` 状态机和 `InflightRequestManager` 仍在 `crates/strategy`，尚未接入这里。

Binance 现货 user data 流会推送余额和订单事件，永续流会推送 `ORDER_TRADE_UPDATE` 和 `ACCOUNT_UPDATE`，目前都只被读取后丢弃；PositionManager 还没有拿到任何交易所仓位。

## 配置和路由

配置使用 `strategy.toml`。`topics` 决定行情服务的订阅，以及需要为哪些交易所创建私有连接器；instrument 列表不传给连接器，因为私有连接不按 instrument 订阅。`demo` 决定连接器使用 demo 还是实盘端点，也决定 Gnosis 请求的 `binance_{demo,real}` id；`strategy_name` 用于行情订阅和控制 API；`http_port` 决定控制 API 在 `127.0.0.1` 上的端口。`[gnosis_client]` 必须配置，部署脚本从行情服务配置复制这台机器的 Gnosis 客户端密钥；策略用它向 Phanes 取得 `BinanceApiKey`。当前实现按一个策略绑定每个交易所的一个账户处理，不发送账户字段。

控制 API 的 `/info` 返回 git commit、策略名、`demo`、UTC 服务器时间和构建类型（`release` 或 `debug`）；`/connected_apis` 返回策略连接器直接调用的交易所端点。新框架里的策略通过 `exchanges::connected_apis()` 返回 Binance 的私有流端点；`latency_analyzer` 和 `market_data_recorder` 不直接连接交易所，所以它们的列表为空。服务只绑定回环地址。

## 测试

单元测试覆盖：

- 配置里的 topic 决定需要哪些交易所的连接器；
- 共享 WebSocket 层：握手请求头和帧传输、心跳、Ping/Pong、Close、超时、连接丢失、内核时间戳；
- Binance 私有流：请求签名、请求 id 和参数、敏感 URL 的日志脱敏、API key 请求头的敏感性、listenKey URL、现货订阅请求、永续 listenKey 连接和 mock venue；
- 策略控制 API：`/info` 的字段和 UTC 时间、`/connected_apis` 的 JSON；
- OKX dummy 连接器保持等待，不自行结束。

## 当前边界

- Binance 的现货和永续 user data stream 已经连接并订阅，事件暂不解析；PositionManager 尚未收到仓位更新，订单回报也尚未接入。
- 下单连接和订单 placement 尚未实现；当前 Binance 连接器只订阅回报流，不连接下单端点。
- OKX 连接器仍是 dummy。
- OrderManager/PositionManager 没有状态、订单命令或恢复逻辑。
- 仓位流连接时和重连后都没有初始快照，仓位不变时也不周期推送；启动和重连的查询恢复方式仍待定。
- 共享 WebSocket 层的异步连接已实现；主线程下单连接所需的同步 nonblocking 驱动尚未实现。
- 策略目前只能在 `on_market_data` 中收到行情，不能提交订单或显式读取仓位。
- `strategy_scaffold` 只初始化日志并运行框架，没有 Celestia 上报、进程监控、panic hook 或信号退出；现有的 `latency_analyzer` 和 `market_data_recorder` 仍使用各自的启动流程，尚未迁移到这个框架。
