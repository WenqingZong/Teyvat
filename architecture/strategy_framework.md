# 策略执行框架 strategy framework

本阶段实现的是策略进程的脚手架：主线程消费共享内存行情，非热路径 runtime 订阅行情服务并驱动交易所连接器，订单和仓位更新经有界队列回到主线程。共享的异步 WebSocket 连接层在 layline，MDP 和策略共用。Binance 连接器已经实际建立并订阅现货和 USDⓈ-M 永续的 user data stream，但收到的消息暂时不解析；OKX 连接器仍是 dummy。OrderManager 已经能在主线程上通过自己持有的同步非阻塞下单连接发送 Binance place/cancel，收到的应答只打印，不解析；PositionManager 仍是占位实现。

## 代码分布

- `crates/strategy/src/framework.rs`：`StrategyNonHotPathRuntime::start` 创建非热路径 runtime 并启动进程监控和 Celestia reporter；`run` 使用这个 runtime 订阅行情服务、按交易所创建连接器，并在调用线程上运行主循环。
- `crates/strategy/src/server.rs`：策略自己的本地控制 API，只提供 `GET /info` 和 `GET /connected_apis`；绑定 `127.0.0.1:http_port`，运行在背景 runtime 上。
- `crates/strategy/src/connector.rs`：`ExchangeConnector` 接口、`ExchangeUpdate` 和连接器运行循环；这里不包含任何交易所专属代码。
- `crates/strategy/src/exchanges/`：各家交易所的连接器实现；`mod.rs` 把交易所映射到具体连接器。`binance/` 包含 Binance user data stream 的端点、签名、listenKey 和连接维护；`okx.rs` 目前是 dummy。具体连接器依赖 `connector.rs` 的接口，所以这个映射留在具体类型旁边，`connector.rs` 不依赖任何交易所。
- `crates/strategy/src/order_entry.rs`：同步下单连接的 connection 接口、连接键和后台移交的 session；不包含交易所协议。
- `crates/strategy/src/exchanges/binance/order_entry.rs`：Binance WebSocket API 下单连接的建立、签名、place/cancel 编码、非阻塞读写和心跳；应答只打印。
- `crates/strategy/src/order_manager.rs`：`OrderManager` 的订单表、下单连接表、策略直接命令和只读在途订单接口；它接收的 `OrderUpdate` 目前仍只打印。
- `crates/strategy/src/position_manager.rs`：`PositionManager` 占位状态和它接收的 `PositionUpdate`。
- `crates/layline/src/websocket/`：MDP 和策略共用的异步 WebSocket client、连接状态机、心跳、Ping/Pong/Close、测试用 mock venue。交易所专属的握手、认证、订阅、请求和消息解析不在这里。
- `crates/layline/src/gnosis/client.rs`：MDP 和策略共用的 Phanes Gnosis HTTP 客户端；策略通过它取得 `BinanceApiKey`。
- `src/bin/strategy_scaffold.rs`：开发用脚手架二进制，加载 `strategy.toml`，订阅行情并打印每个 topic 的第一条行情。

`Strategy` trait 在 `crates/strategy/src/strategy_trait.rs`，只有一个入口 `on_market_data`。框架在同一个主线程调用它，并传入 `&mut OrderManager` 和 `&PositionManager`。策略通过 `place`、`cancel`、`amend` 直接操作订单，通过 `in_flight_orders` 读取当前在途订单；它不接触连接、请求号或签名。不交易的策略直接忽略这两个参数。策略在构造前先调用 `StrategyNonHotPathRuntime::start`，从它取 runtime handle 和 Celestia sample sender；策略自己的周期任务和延迟样本因此也使用 framework 的 runtime 和 reporter。

## 启动和线程

`StrategyNonHotPathRuntime::start` 在构造策略之前应用配置里的 CPU 亲和性，创建一个只有一个 worker、名为 `non-hot-path` 的多线程 tokio runtime，并在这个 runtime 上启动进程监控和 Celestia reporter。之后策略用它的 handle 和 sample sender 构造自己的周期任务；`framework::run` 接管 runtime，启动控制 API，用 `ProviderSession` 订阅配置里的全部 topic，启动 `/resubscribe` 后台任务，打开共享内存 ring，然后进入主循环。信号到达时 reporter 结束，watcher 调用 binary 提供的退出函数；binary flush 日志并退出，主循环由进程退出终止，不做每轮 shutdown 检查。如果配置了 `[affinity]` 的 `poller`，主线程在进入循环前绑定到那个 CPU；非热路径任务在 housekeeping CPU 上。

非热路径 runtime 还拥有连接器任务和下单连接的后台服务。连接器按配置中出现的交易所创建，不接收 instrument 列表：订单更新和仓位更新的私有 WebSocket 都是账户级的，不按 instrument 订阅。配置里的 `topics` 仍由 `ProviderSession` 按完整 topic 订阅行情，并决定哪些交易所需要连接器；`topics` 里出现 Binance 现货或永续时，后台同时为对应的下单连接发起连接。

主循环每轮先更新行情服务发来的 instrument rules，接收后台建立好的下单连接，按各自的截止时间非阻塞读写下单连接，再非阻塞检查一次更新队列，最后调用 `MarketDataReader::poll`，把行情交给策略的 `on_market_data`，同时传入主线程的 `OrderManager` 和 `PositionManager`。策略在回调里调用 `place`/`cancel` 时，`OrderManager` 立即把请求交给同线程的下单连接。行情和交易所更新之间没有全局顺序；先处理更新只是为了让策略在下一批行情决策前用上已知状态。`run` 没有正常退出路径，`MarketDataReader` 返回错误时向上返回；非热路径任务随 runtime 一起销毁。

连接器到主线程使用一个有界的 `tokio::sync::mpsc` 队列，订单和仓位更新都通过 `ExchangeUpdate` 进入，主线程按变体分给对应的管理器。队列满时连接器任务等待，不丢更新。当前 Binance 收到的私有流消息尚未解析，因此还没有更新进入这个队列；这属于下一步解析工作。下单连接建立完成后走另一条无界 channel，把带 key 和代次的 session 交给主线程。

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

OKX 连接器仍是 dummy，`next_update` 持续等待，不打开 socket。OKX 下单连接尚未实现。

## 下单连接和 OrderManager

下单连接按“交易所 + 市场类别”区分，Binance 现货和 USDⓈ-M 永续各一条；连接表用 `HashMap`，不需要有序遍历。后台服务负责建立连接：取 API key，解析 DNS，建立 TCP/TLS，完成 WebSocket 握手，然后把 session 交给主线程。主线程之后独占 session，签名、编码请求、读写和心跳都在主线程完成；后台不再读取或持有已交出的连接。

每条连接有代次。主线程只接受当前代次的连接；发现读失败、Close、心跳超时或写失败后丢弃 session，提升代次并通知后台重建。后台按退避重试，成功后带代次交回。旧代次的迟到连接直接丢弃。

`OrderManager` 只保存本进程的订单和下单连接。策略显式调用：

- `place`：传入已经填好 `client_order_id` 的 `Order`，策略用纳秒时间戳生成这个 id。`OrderManager` 做预检查、连接检查和 instrument rule 检查，建立 place 请求并写入 `waiting_place`，然后立即尝试写出。
- `cancel`：按 client order id 找到订单，建立 cancel 请求、写入 `waiting_cancel` 和 `desired_state = Canceled`，然后尝试写出。请求交给连接后订单仍在在途表里；本轮不解析应答确认结果。
- `amend`：接口保留，当前返回未实现。Binance 现货需要 `cancelReplace`，永续需要 `order.modify`，它们的请求和订单号语义不同。
- `in_flight_orders`：返回当前订单表的只读引用，供策略查看。

预检查失败（包括重复 client order id、订单字段非法、已有在途 cancel）返回 `OrderCommandError::PreCheckRejection`；没有下单连接、订单不存在、缺少 instrument rule 等工程错误用其他变体。请求的 `id` 在发送时取纳秒时间戳，请求放在 `InflightRequestManager` 里，发送后进入 `PendingAck`；不维护 last id，也不保存已完成请求或已完成订单的历史。一个请求一旦交给连接就按“可能已到达交易所”处理，不自动重发。连接不可用时，`place`/`cancel` 返回本地错误，不留下订单或请求；策略可以稍后重试。

同步下单连接直接使用 tungstenite 的同步实现：握手在后台完成，之后把 socket 设为非阻塞；主线程在 `WouldBlock` 时保留 tungstenite 的写缓冲并等下一次轮询。它复用 layline 的 `Heartbeat` 值和日志脱敏约定，但不使用 tokio 的 `WebSocketConnection`，因为那条连接绑定异步 runtime，不能交给没有 tokio runtime 的主线程。

## 共享 WebSocket 层

`layline::websocket` 从 MDP 原有的 `exchanges/websocket/` 提取而来，MDP 现在也使用它。它包含：

- `WebSocketClient` trait、生产 `TungsteniteClient`、`Header` 和 `WebSocketTarget`；
- `WebSocketConnection`、`Heartbeat`、`Keepalive`、`ReceivedMessage`，负责 ping/pong、Close、心跳、超时、取消安全和重连所需的连接生命周期；
- `layline::websocket::testing` 的 mock venue，供 MDP 和策略测试共用。

每个 `TimestampedTcpStream` 都启用 `SO_TIMESTAMPING` 并在每次读取时记录内核和用户态接收时间；`ReceivedMessage` 总是带这些字段，MDP 用来算延迟，策略的私有流忽略它们。`WebSocketConnection` 不自己重连：它读失败时断开并返回错误，由交易所连接器带上自己的订阅或 listenKey 重新连接；Binance 的重连在 `exchanges/binance/user_data.rs`。MDP 的 `EndpointSet`、topic 订阅和恢复计划仍在 MDP 的 `exchanges/websocket/endpoint_set.rs`，没有进入共享层。

`Header` 的值和 `WebSocketTarget` 的 URL 都放在 `secrecy::SecretString` 里；`WebSocketTarget` 另外保存一个日志用 URL，启动日志、错误和关闭日志只使用日志 URL。Binance 永续流把 listenKey 放在实际 URL 的路径中，日志 URL 是 `.../private/ws/<redacted>`，listenKey 和 API key 都不出现在日志里。

## 订单和仓位

`OrderUpdate` 带 instrument、client order id、可选的交易所 order id 和现有状态机的 `ExchangeReport`；`PositionUpdate` 分为带符号数量的永续仓位和币种余额。`OrderManager` 的订单表保存本进程的订单，但其 `on_order_update` 目前仍只打印；`Order` 状态机和 `InflightRequestManager` 还没有接到下单连接或私有回报流。`PositionManager` 仍是空 struct，只打印收到的更新。

Binance 现货 user data 流会推送余额和订单事件，永续流会推送 `ORDER_TRADE_UPDATE` 和 `ACCOUNT_UPDATE`，目前都只被读取后丢弃；PositionManager 还没有拿到任何交易所仓位。

## 配置和路由

配置使用 `strategy.toml`。`topics` 决定行情服务的订阅，以及需要为哪些交易所创建私有连接器；instrument 列表不传给连接器，因为私有连接不按 instrument 订阅。`demo` 决定连接器使用 demo 还是实盘端点，也决定 Gnosis 请求的 `binance_{demo,real}` id；`strategy_name` 用于行情订阅和控制 API；`http_port` 决定控制 API 在 `127.0.0.1` 上的端口。`[gnosis_client]` 必须配置，部署脚本从行情服务配置复制这台机器的 Gnosis 客户端密钥；策略用它向 Phanes 取得 `BinanceApiKey`。当前实现按一个策略绑定每个交易所的一个账户处理，不发送账户字段。

控制 API 的 `/info` 返回 git commit、策略名、`demo`、UTC 服务器时间和构建类型（`release` 或 `debug`）；`/connected_apis` 返回策略连接器直接调用的交易所端点。所有使用 framework 的策略都通过 `exchanges::connected_apis()` 返回其 topic 涉及交易所的私有流和下单连接端点；`latency_analyzer` 和 `market_data_recorder` 本身不使用订单接口，但框架仍按 topics 为它们建立私有流和下单连接。服务只绑定回环地址。

## 测试

单元测试覆盖：

- 配置里的 topic 决定需要哪些交易所的连接器；
- 共享 WebSocket 层：握手请求头和帧传输、心跳、Ping/Pong、Close、超时、连接丢失、内核时间戳；
- Binance 私有流：请求签名、请求 id 和参数、敏感 URL 的日志脱敏、API key 请求头的敏感性、listenKey URL、现货订阅请求、永续 listenKey 连接和 mock venue；
- OrderManager：没有连接时本地拒绝、安装 mock session 后 place/cancel 交给连接、在途订单只读视图；
- Binance 下单请求签名；
- random strategy 的数量计算不超过名义金额上限；
- 策略控制 API：`/info` 的字段和 UTC 时间、`/connected_apis` 的 JSON；
- OKX dummy 连接器保持等待，不自行结束。

## 当前边界

- Binance 的现货和永续 user data stream 已经连接并订阅，事件暂不解析；PositionManager 尚未收到仓位更新，订单回报也尚未接入。
- Binance 的主线程下单连接已经实现，支持 place 和 cancel 的请求发送与应答打印；应答不解析，Order 状态不推进，启动/重连不查询 live orders。
- OKX 连接器仍是 dummy，OKX 下单连接尚未实现。
- `amend` 只有接口，没有交易所实现。
- `OrderManager` 不保存已完成订单或请求历史；连接不可用时的命令不排队。
- 仓位流连接时和重连后都没有初始快照，仓位不变时也不周期推送；启动和重连的查询恢复方式仍待定。
- 策略在 `on_market_data` 中通过 `OrderManager` 提交 place/cancel 并读取在途订单；`PositionManager` 已经传入，但仍未提供实际仓位数据。
- `strategy_scaffold` 和 `random_strategy` 只初始化日志并运行框架；`random_strategy` 仅用于 demo 验证下单/撤单和收集交易所应答，不解析应答。
- `latency_analyzer` 和 `market_data_recorder` 已迁移到 `framework::run`；延迟窗口定时器、行情打印、ClickHouse writer 和历史拉取都使用 framework 的 runtime。所有基于 framework 的策略都会启动进程监控和 Celestia reporter。
