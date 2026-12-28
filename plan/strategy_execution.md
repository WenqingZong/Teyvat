# 策略执行计划

状态：只读消费者与双热核交易策略的职责拆分、共享 `layline::websocket`（开启 `TCP_NODELAY`）、无锁 SPSC 双工跨核队列、Binance 现货与 USDⓈ-M 永续按需启动的私有流及下单连接、栈分配 `ClientOrderId` / `ExchangeSymbol`、`OrderManager` 的 `InstrumentRule` 预检查与 `CommandNotSent` 回滚，以及 `Strategy` 通知回调体系均已实现，细节见 [`architecture/strategy_framework.md`](../architecture/strategy_framework.md) 和 [`architecture/order.md`](../architecture/order.md)。下单应答和私有流消息目前打印日志，尚未解析。本文只保留尚未实现的设计。

## 剩下要做的部分

1. **解析下单应答和订单回报。** 热核心 2 上的下单连接应答负责请求结果与交易所 `order_id` 补全，私有回报流负责订单事实；两者都在热核心 2 解析为 `ExecutionEvent` 后经同一条 SPSC 事件队列送回热核心 1，由 `OrderManager` 推进 `Order` 状态机并触发 `Strategy::on_order_event`。
2. **订单回报流同步。** 启动和重连时先接收并缓冲订单事实，再由慢速 runtime 查询 live orders，最后合并快照送入热核心 1。同步完成前不接受新的 place/amend；cancel 只要求下单连接就绪。
3. **未知结果恢复。** 下单连接在 `send_text` 途中或发出后断连时，请求处于 `PendingAck` 结果未知态，不能换请求号重发；需要按 client order id 查询或依靠回报流补全。未上链的 `CommandNotSent` 已由框架自动回滚。
4. **Amend。** Binance 现货需要 `order.cancelReplace`，永续需要 `order.modify`；当前接口保留但返回未实现。订单不直接改价格和数量，等交易所确认后再更新本地状态。
5. **PositionManager 初始同步与双流竞态防护。** Binance 仓位回报流连接时和重连后都没有初始快照，仓位不变时也不周期推送；启动和重连需主动查询快照，并确认订单成交回报早于账户仓位回报到达时的净敞口口径。

## 线程和连接边界（已实现）

- 热核心 1（`poller` 主线程，无 Tokio）：运行 `Strategy`、`OrderManager` 和 `PositionManager`，忙轮询共享内存行情 ring 与 SPSC 事件队列，稳态零系统调用。
- 热核心 2（`execution` 线程，`current_thread` runtime）：统一通过 `layline::websocket` 持有各 `(Exchange, UnderlyingType)` 的下单连接与私有流，绑核时忙轮询 SPSC 命令队列与 socket，未绑核时按需唤醒。
- 慢速后台（`non-hot-path` housekeeping runtime）：承担 DNS 解析、Phanes Gnosis 取密钥、HTTP `listenKey` 创建/续期、行情订阅租约、控制 API、进程监控和 Celestia 上报。

## Binance 的已知约束

- 下单 WS API：现货 `order.place` / `order.cancel`，永续 `order.place` / `order.cancel`；现货改价用 `order.cancelReplace`，永续用 `order.modify`。
- 现货 `order.place` 的成功应答可能是 `ACK` 或 `FULL`；永续默认返回完整订单对象。失败统一是 `status = 400` 加 `error.code/msg`。
- 现货 `executionReport` 和永续 `ORDER_TRADE_UPDATE` 都可能早于下单应答到达；回报流必须先建立并开始接收，再发下单请求。
- 两类订单回报都没有 update id/sequence；合并只能依靠订单状态、累计成交量等可验证字段。
- 持仓/余额回报没有初始快照，重连也不补发；启动和重连必须主动查询。
- 永续模拟盘的下单 WS API 端点是 `wss://testnet.binancefuture.com/ws-fapi/v1`；现货是 `wss://demo-ws-api.binance.com/ws-api/v3`。
