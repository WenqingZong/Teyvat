# 策略执行计划

状态：策略执行脚手架、共享异步 WebSocket 层、Binance 现货和 USDⓈ-M 永续 user data stream 订阅、主线程同步下单连接以及 `OrderManager` 的 place/cancel 请求发送已经实现，细节见 [`architecture/strategy_framework.md`](../architecture/strategy_framework.md) 和 [`architecture/order.md`](../architecture/order.md)。下单应答和订单回报目前都只打印，不解析。本文只保留尚未实现的设计。

## 剩下要做的部分

1. **解析下单应答和订单回报。** 下单连接应答负责请求结果，订单回报流负责订单事实；订单状态由现有 `Order` 状态机推进。回报流仍在后台 runtime，OrderManager 在主线程接收归一化事件。请求只保留下发到最终结果前的在途记录，不保留完成历史。
2. **订单回报流同步。** 启动和重连时先接收并缓冲订单事实，再查询 live orders，最后合并快照。同步完成前不接受新的 place/amend；cancel 只要求下单连接就绪。
3. **未知结果恢复。** 连接断开或超时后，已经交给连接的请求不能换请求号重发。需要按 client order id 查询或依靠回报补全；查询由后台执行，OrderManager 决定查哪些订单。
4. **Amend。** Binance 现货需要 `cancelReplace`，永续需要 `order.modify`；当前接口存在但返回未实现。订单并不直接改价格和数量，等交易所确认后再更新本地状态。
5. **PositionManager。** Binance 的仓位回报流连接时和重连后都没有初始快照，仓位不变时也不周期推送；启动和重连的查询恢复方式仍待定。
6. **策略读取仓位/订单状态。** 目前策略在 `on_market_data` 中收到 `&mut OrderManager` 和 `&PositionManager`，订单只能读取在途订单，仓位接口尚未接入；不新增 `Strategy` 的订单事件回调。

## 线程和连接边界（已实现）

- 策略、`OrderManager` 和 `PositionManager` 在主线程；行情 ring、策略命令和下单连接读写都在这里。
- 下单连接由主线程独占，后台只负责建立和重建并交回连接。订单回报流、仓位回报流、HTTP 查询和行情订阅在非热路径 runtime。
- 下单连接按“交易所 + 市场类别”区分，Binance 现货和永续各一条；连接表用 `HashMap`。
- 主线程连接有代次，旧代次的迟到连接直接丢弃。断联后后台按指数退避重建。

## Binance 的已知约束

Binance 模拟盘的实测记录在 `tmp/binance_demo_api_report.md`（临时文件，未纳入版本库）。对下一步解析有影响的结论：

- 下单 WS API：现货 `order.place` / `order.cancel`，永续 `order.place` / `order.cancel`；现货改价用 `order.cancelReplace`，永续用 `order.modify`。
- 现货 `order.place` 的成功应答可能是 `ACK` 或 `FULL`；永续默认返回完整订单对象。失败统一是 `status = 400` 加 `error.code/msg`。
- 现货 `executionReport` 和永续 `ORDER_TRADE_UPDATE` 都可能早于下单应答到达；回报流必须先建立并开始接收，再发下单请求。
- 两类订单回报都没有 update id/sequence；合并只能依靠订单状态、累计成交量等可验证字段。
- 持仓/余额回报没有初始快照，重连也不补发；启动和重连必须主动查询。
- 永续模拟盘的下单 WS API 端点是 `wss://testnet.binancefuture.com/ws-fapi/v1`；现货是 `wss://demo-ws-api.binance.com/ws-api/v3`。
