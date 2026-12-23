# 订单管理器与交易所接入计划

状态：尚未实现。单订单状态机和在途请求管理已经实现，行为见 [`architecture/order.md`](../architecture/order.md)。本文保留 OrderManager 及其上层回报处理的设计；策略线程、连接所有权、下单连接和共享 WebSocket 设计见 [`strategy_execution.md`](strategy_execution.md)。

每个策略有一个 OrderManager，持有该策略的订单集合和在途请求表。它负责：

- 接受策略的 place、amend、cancel 命令，做准入和预检查。
- 分配 `RequestId`，创建、推进和删除 `InflightRequestManager` 中的请求。
- 向下单连接交出请求，接收归一化后的交易所回报，并把事件串行地应用到对应订单。
- 同步 `Order.waiting_*` 与 `InflightRequestManager`，保留已结束请求的历史。
- 处理撤单意图和重试；下单连接只负责传输，不解释状态。

所有订单操作逐个处理，不使用 batch。

## 策略命令和预检查

- 新的 `Order` 由调用方用公开字段构造，初始 `desired_state` 为 `Live`；OrderManager 接受它的 place、amend、cancel 命令并接管后续生命周期。
- `amend` 只在 `desired_state = Live` 且 `waiting_amend` 为 `None` 时接受；否则返回 `PreCheckAmendRejectionReason::OrderCanceling` 或 `AmendAlreadyInFlight`。终态策略命令是无效事件，不能建立请求。
- 策略 `cancel` 把 `desired_state` 设为 `Canceled`，重复命令幂等；之后不再接受新的 amend。
- 每个请求先在 `InflightRequestManager` 中处于 `PendingSent`。预检查只对这个阶段的请求有效；拒绝时删除请求并把 `PreCheckRejection` 交给 Order。Order 的等待指针只在请求获准并交给下单连接时设置，所以 pre-check 拒绝时对应指针必须仍为 `None`。
- `Cancel` 的本地撤回分支由 OrderManager 判断：place 请求确定未发出，且没有其他未结束请求时，删除这个 place 请求，调用 `Order::cancel_before_place_sent`，不建立 cancel 请求。其余情况只设置撤单意图，由交易所流程处理。
- 其他情况需要 cancel 请求时，只在 `New`/`Live` 且没有在途 cancel 请求时建立；cancel 可以在 place 确认之前发出。
- `cancel` 请求被拒绝或交易所返回订单不存在时，只结束这次尝试，不改变 `desired_state`。只要订单仍非终态，协调器要在没有在途 cancel 请求时重试；当前代码没有这个协调器。
- 订单回报流尚未完成启动/重连同步时，新的 place 和 amend 被本地拒绝；撤单不受这个条件限制。订单回报流的同步状态由连接层提供。

请求交给下单连接时调用 `InflightRequestManager::mark_sent`；发送失败/超时仍停留在 `PendingSent` 的请求继续由预检查流程处理。RequestId 必须由 OrderManager 生成并保持唯一，不能使用会随进程重启归零的每个 manager 自增计数器；可以使用非零纳秒时间戳，但时间戳本身不保证唯一，必须检查或使用更强的生成器。`InflightRequestManager::start` 会拒绝覆盖已有 id。

## 请求历史和迟到报告

`InflightRequestManager` 只保存在途请求，收到最终结果后删除。OrderManager 自己保存已结束请求的标识和结果，或从交易所响应得到足以归属到具体请求的标识。至少需要满足：

- 最终结果可以没有 ack，也可以先于 ack 到达。请求仍在 `PendingSent` 时收到交易所响应是无效事件；最终结果结束后再收到对应最终结果是无效事件，幂等成功结果的两次通道推送除外。
- 已结束请求的迟到 ack 只更新历史并打印 warn，不改变订单状态和已经得到的请求结果。连续两次同类型请求时，迟到 ack 必须按请求身份归属，不能只按“同类型最多一个在途请求”判断。
- 同一个订单可以同时有 place、cancel、amend 请求，每种最多一个；不同的请求阶段必须由 OrderManager 校验。`Order::on_exchange` 接受没有 request id 的归一化报告，并且不检查报告属于哪个请求，所以调用 Order 前必须先完成这一步。
- 交易所主动撤单可以在没有 cancel 请求时发生；作为 cancel 请求回答的 `Canceled` 必须有匹配的在途 cancel 请求。
- `Placed` 的幂等重复报告、`Canceled` 在 `Canceled` 下的重复报告，以及已有订单状态能够证明的重复的 `OrderNewFill`/`OrderFilled`，按迟到处理；其余无对应请求的最终结果按无效事件处理。上述请求归属和迟到/无效判断由 OrderManager 实施；Order 已实现的状态转移见 [`architecture/order.md`](../architecture/order.md)。

交易所返回的请求结果需要关联到本地 `RequestId`。ExchangeReport 目前不携带 request id；OrderManager 需要在订单和请求记录之间保留所需映射，并用它校验报告。`RequestRecord.client_order_id` 是请求表记录的外部订单键。

## 交易所订单事实和快照

Order 目前只接收归一化报告和累计成交量；以下数据合并还没有实现，需要由 OrderManager 或 Order 的补充接口完成：

- 交易所订单号在订单被接受后写入 `Order.order_id`。在 place 确认前它保持 `None`，不能用它关联请求。
- 交易所消息可以携带订单快照。快照的版本比本地新时先应用快照：更新价格、数量、成交量和状态，可以把 `New` 推进到 `Live` 或终态。优先使用交易所的 update id 或订单版本；没有时至少使用累计成交量等可单调验证的字段。
- 终态不可逆转。两份更新的订单事实给出不同终态，或较新的事实试图增加终态订单的累计成交量，是无效事件，不进行核对，直接 panic。
- 订单事实证明 place 成功后 place 请求结束，之后等待指针不会再出现；这一点 Order 已经在离开 `New` 的分支中处理。终态不结束仍在途的 amend/cancel 请求。

## 并发和事件调度

- 同一订单的策略命令、预检查结果、交易所 ack、最终结果和订单事实必须在同一个串行化点依次应用。所有订单和请求在策略主线程上串行处理，不按订单并行。
- 串行只要求状态变更和事件处理顺序一致，不是等待一个网络请求返回后才发下一个。下单请求由主线程交给下单连接并尝试直接写出，不经过后台 runtime 或命令队列；交易所回报由后台 runtime 接收、归一化为事件后经有界队列送回主线程。HTTP 只用于查询与恢复，不作为下单入口。多个请求可以同时在途，回报可以任意交错。
- 一个 amend 在途时拒绝第二个 amend；`desired_state = Canceled` 后不再接受新的 amend。撤单在准入和协调上优先于 amend，但不改变已经发出的 amend 请求。
- OrderManager 是 `Order` 和 `InflightRequestManager` 的同步点；Order 的等待指针只在请求交给下单连接时设置，最终结果由 Order 清除指针，请求表由 OrderManager 在对应路径删除或完成。

## 还需要补回的测试

当前测试在 `order.rs` 和 `order_request.rs` 的测试模块顶部列出了 OrderManager 落地后要补回的场景：

- 请求仍在 `PendingSent` 时收到交易所报告；
- 已结束请求的迟到 ack 和重复最终结果的归属；
- 等待指针与在途请求记录的同步；
- 本地撤回的完整准入条件；
- amend 准入拒绝（已有在途 amend，或订单正在撤单）。
- 订单回报流未同步时拒绝 place、amend，但允许撤单。
