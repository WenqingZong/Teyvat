# 订单管理器与交易所接入计划

状态：`OrderManager` 的显式命令接口、`InstrumentRule` 预检查、只读在途订单表、跨核无锁 SPSC 命令/事件闭环以及热核心 2 的 Binance 下单连接已经实现，行为见 [`architecture/strategy_framework.md`](../architecture/strategy_framework.md) 和 [`architecture/order.md`](../architecture/order.md)。Binance 的 place/cancel 请求可以发出，但收到的应答只打印，不解析。本文只保留尚未实现的部分。

## 解析应答和订单事实

- 解析下单连接请求的应答，把 `status = 200` 关联到对应请求；失败应答转换成该请求的本地拒绝。使用现有的 `InflightRequestManager` 关联请求与应答；请求收到最终结果后立即删除，不保留历史。
- 解析 Binance 订单回报流，归一化成现有 `ExchangeReport`，再交给 `Order::on_exchange_report`。回报流由热核心 2 连接器持有，OrderManager 只接收归一化更新。
- 应答和回报都已经到达时，以订单回报为准推进订单状态；下单应答只负责请求结果和补交易所订单号，不能把应答里的状态当成最终订单状态。
- 迟到应答或重复最终结果没有历史可查，只打印 warn，不改变订单，也不建立新的完成记录。同一个 client order id 不会重新进入在途表。
- `place`、`amend`、`cancel` 已经建立的等待关系必须与在途请求表同步；`Order` 的 `waiting_*` 字段在请求交给连接时写入，在最终结果到达时清除。

## 订单回报流同步和恢复

- 启动或订单回报流重连后，后台先开始接收并缓冲订单事实，再查询 live orders，最后把快照和缓冲事件按顺序交给主线程。回报流同步完成前，新的 place/amend 不能发送；取消只要求下单连接就绪。
- 订单回报流断开时，OrderManager 必须知道它未同步。这个状态由后台连接器通过 update 队列送入主线程，不在 OrderManager 里另建一套网络连接。
- 下单连接断开时，已经交给连接、结果未知的请求不能换请求号重发。恢复方式要么按 client order id 查询，要么等待回报流补发订单事实；查询由后台执行，OrderManager 决定查哪些订单。
- live orders 初始快照、增量回报和查询结果的合并规则需要和 `Order` 的版本判断一起实现；当前没有序列号，至少要用状态和累计成交量校验单调性。

## Amend 和撤单

- `amend` 需要交易所请求映射：Binance 现货是 `order.cancelReplace`，USDⓈ-M 是 `order.modify`。两者对 order id、client order id 和订单是否易号的处理不同，不能只在 `Order` 上直接覆盖价格和数量。
- amend 请求一个订单同时只能有一个；下单连接就绪、订单非终态、尚未在撤单时才能接受。交易所拒绝后要保留原条款。
- 撤单当前只在 `cancel` 调用且连接就绪时发送，没有自动重试。以后是否在连接恢复后重试未完成的撤单，取决于订单回报流能否确认上一笔 cancel 的结果；在无法确认时重发 cancel 是可接受的幂等操作，但必须有明确的请求归属。

## 还需要补回的测试

`order.rs` 的测试模块顶部列出了尚未覆盖的场景。接入 OrderManager 后至少还需要：

- 请求仍在 `PendingSent` 时收到交易所报告；
- 等待指针与在途请求记录的同步；
- 应答、拒绝和订单事实到达顺序任意时的处理；
- 回报流未同步时拒绝 place/amend，但允许 cancel；
- 重连后不重发已知交给连接的请求。
