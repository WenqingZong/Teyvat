# 订单状态机 order

单订单状态机和在途请求表在 `crates/morax`：

- `crates/morax/src/order.rs`：订单字段、状态转移、预检查拒绝和交易所回报处理。
- `crates/morax/src/order_request.rs`：在途交易所请求的 `InflightRequestManager`。

这两部分都是纯内存结构，不做网络 I/O，也不持有订单集合。`OrderManager` 已经实现策略的直接 place/cancel 命令、时间戳编号、热核心 2 下单连接和只读订单表，并在发送时写入 `Order.waiting_*`、驱动在途请求到 `PendingAck`；见 [`architecture/strategy_framework.md`](strategy_framework.md)。下单应答和订单回报还没有解析，所以请求不会由网络事件完成；完成这两步的计划见 [`plan/order_manager.md`](../plan/order_manager.md)。

## 标识

三个 ID 类型都定义在 `order.rs`：

- `OrderId = String`：交易所分配的订单号。只有交易所接受订单之后才有值，`Order.order_id` 因此是 `Option<OrderId>`。
- `ClientOrderId`：最多 36 个 ASCII 字符（字母、数字、`-`、`_`）的定长栈内联标识，实现 `Copy`、零堆分配，可直接从纳秒时间戳在栈上格式化（`ClientOrderId::from_nanoseconds`）。创建订单时就有，始终存在。
- `RequestId = NonZeroU64`：本地请求号，`OrderManager` 在创建请求时用纳秒时间戳生成。没有自增计数器，也没有 last request id；请求结束即删除。

请求表用 `ClientOrderId` 关联订单，而不是 `OrderId`；交易所回报只携带客户端订单号时不需要先知道交易所订单号。

## Order 数据模型

`Order` 的字段全部公开，没有构造函数，创建订单时用字段名构造，避免多个同类型参数在位置参数中写反。字段包括：

- 身份和条款：`client_order_id`、`order_id: Option<OrderId>`、`order_type`、`instrument`、`side`、`price`、`size`、`post_only`、`reduce_only`。`OrderType` 只有 `Limit` 和 `Market`；当前它只是数据字段，不校验 market 单的价格。
- 进度：`status`、`filled_size`。`filled_size` 是交易所报出的**累计成交量**，不是增量。
- 策略意图：`desired_state`，只有 `Live` 和 `Canceled`。它是独立的 `DesiredState`，不是 `OrderStatus`。
- 等待指针：`waiting_place`、`waiting_cancel`、`waiting_amend`，都是 `Option<RequestId>`。

### OrderStatus

| 状态 | 含义 | 终态 |
|---|---|---|
| `New` | 订单已创建，交易所尚未确认接受 | 否 |
| `Live` | 交易所已接受订单，允许部分成交 | 否 |
| `Rejected` | place 被预检查或交易所拒绝 | 是 |
| `Canceled` | 交易所撤销，或发送前由策略撤回 | 是 |
| `Filled` | 全部成交 | 是 |

只允许以下转移：

- `New → Live`、`New → Rejected`、`New → Canceled`、`New → Filled`
- `Live → Canceled`、`Live → Filled`
- `Rejected`、`Canceled`、`Filled` 不再变化

部分成交不是单独的状态，仍为 `Live`，成交量在 `filled_size` 中。终态原因由导致终态的事件保留，不从状态名反推。

### waiting 指针

等待指针只表示 Order 当前期待结果的请求：

- `cancel(request_id)` 由 OrderManager 在预检查通过、准备把请求交给发送侧时调用，写入 `waiting_cancel` 并把 `desired_state` 改为 `Canceled`；`amend(request_id)` 的状态机方法已经存在，但 `OrderManager::amend` 目前仍返回 `AmendNotImplemented`，尚未接入。
- pre-check 阶段的请求不写入等待指针，因此 `on_pre_check_rejection` 要求相关指针已经是 `None`；发送前撤回的 `cancel_before_place_sent` 也要求 `waiting_place` 已经是 `None`。这两个方法目前只有单元测试，OrderManager 尚未调用它们（见 `plan/order_manager.md`）。
- 交易所最终结果由 Order 处理后清除对应指针；终态不会自动清除无关的 amend/cancel 请求。
- ack 不改变 Order 的任何字段，也不改变等待指针。

Order 没有单独设置初始 `waiting_place` 的方法；初始订单由调用方构造字段，`OrderManager` 在 place 请求交给发送时写入它。

### desired_state

`desired_state` 只记录策略意图，不属于订单状态机：

- 创建时由调用方填 `Live`。
- `cancel(request_id)` 和本地撤回 `cancel_before_place_sent` 把它改为 `Canceled`；一旦改为 `Canceled` 就不再回到 `Live`。
- 风控、交易所报告、成交和订单终态都不会改变它；`desired_state = Canceled` 而实际状态为 `Filled` 或 `Rejected` 是合法组合。
- 终态下的策略命令是无效事件，`amend`/`cancel` 直接 panic。

策略命令的准入条件（`desired_state = Live` 且没有在途 amend）不在 Order 中检查；它属于 OrderManager 的预检查职责。`PreCheckAmendRejectionReason` 中保留了 `AmendAlreadyInFlight` 和 `OrderCanceling` 两个原因，供这部分使用。

## 策略命令

Order 只记录请求指针和订单状态，不检查预检查条件：

- `amend(request_id)`：非终态下把 `waiting_amend` 设为 `Some(request_id)`。
- `cancel(request_id)`：非终态下把 `desired_state` 设为 `Canceled`，并把 `waiting_cancel` 设为 `Some(request_id)`。
- `cancel_before_place_sent()`：只在 `New` 且 `waiting_place` 已经是 `None` 时成立；把 `desired_state` 设为 `Canceled`、状态设为 `Canceled`。调用方需要确认 place request 仍在 `PendingSent`、未交给发送侧，并且没有其他未结束请求；当前 OrderManager 尚未调用它。

终态下调用 `amend` 或 `cancel` 直接 panic；这是设计上视为无效的事件，不是本地拒绝。

## 预检查拒绝

`PreCheckRejection` 有三种变体，每个变体携带 `request_id` 和对应的原因：

```rust
PlaceRejected  { request_id, reason: PreCheckPlaceRejectionReason }
AmendRejected  { request_id, reason: PreCheckAmendRejectionReason }
CancelRejected { request_id, reason: PreCheckCancelRejectionReason }
```

当前原因类型只有以下值：

- `PreCheckPlaceRejectionReason::{RateLimitExceeds { retry_after: Instant }, DuplicateClientOrderId, StatusNotNew, DesiredStateNotLive, OrderIdAlreadyPresent, FilledSizeNotZero, WaitingRequestPresent, NonPositiveSize, NonPositiveLimitPrice, InvalidPriceStep, InvalidQuantityStep, BelowMinimumQuantity, BelowMinimumNotional}`
- `PreCheckAmendRejectionReason::{RateLimitExceeds { retry_after: Instant }, OrderNotFound, AmendAlreadyInFlight, OrderCanceling}`
- `PreCheckCancelRejectionReason::{RateLimitExceeds { retry_after: Instant }, OrderNotFound, CancelAlreadyInFlight}`

其中 `RateLimitExceeds { retry_after }` 携带最早可重试的绝对 `std::time::Instant`，由 `OrderManager` 在核心 1 同步预检查中拒绝时返回给策略自行决定后续动作；当前 `OrderManager` 直接返回 `OrderCommandError::PreCheckRejection`，尚未调用 `Order::on_pre_check_rejection`。

`Order::on_pre_check_rejection` 只判断 `Status` 和等待指针，不检查请求表或请求阶段：

| 当前 status | PlaceRejected | AmendRejected | CancelRejected |
|---|---|---|---|
| `New` | `→ Rejected`（要求 `waiting_place` 为 `None`） | `—`（要求 `waiting_amend` 为 `None`） | `—`（要求 `waiting_cancel` 为 `None`） |
| `Live` | `P` | `—`（要求 `waiting_amend` 为 `None`） | `—`（要求 `waiting_cancel` 为 `None`） |
| `Rejected`、`Canceled`、`Filled` | `P` | `P` | `P` |

所有变体在进入匹配前统一检查订单是否终态；place 分支还要求状态为 `New`。拒绝原因不参与 Order 的状态判断。当前 OrderManager 在本地直接构造 `OrderCommandError::PreCheckRejection`，尚未调用 `Order::on_pre_check_rejection`；接入计划见 `plan/order_manager.md`。

## 交易所报告

交易所报告由 OrderManager 归一化成 `ExchangeReport` 后交给 `Order::on_exchange_report(report)`。报告不携带 request id 或订单号，Order 只按当前 status 处理并清除相应的等待指针；请求身份、请求阶段以及迟到/重复结果的归属尚未在 OrderManager 中校验，见 `plan/order_manager.md`。

### ack

`PlaceAcked`、`AmendAcked`、`CancelAcked` 对 Order 都是 no-op，不改变 status、`filled_size` 和等待指针。`AckReceived` 只是内部请求进度模型，用来统一处理会发 ack 和不会发 ack 的交易所：

- `PendingSent`：请求已建立，尚未交给发送侧。
- `PendingAck`：请求已交给发送侧，等待 ack 或最终结果。
- `AckReceived`：收到了交易所 ack；有些交易所不会发送这一层，因此最终结果仍可以直接到达。

ack 由 OrderManager 的请求表处理；完成历史尚未保存，Order 完全不参与。

### 最终结果和订单事实

`ExchangeReport` 中不携带 request id。Order 只实现 status 层面的转移；请求阶段不合法、迟到 ack、已完成请求的最终结果、连续同类型请求的归属等规则，仍需要在 OrderManager 接入解析时校验和关联。

下表列出 Order 对非 ack 报告的状态处理。`—` 表示 status 不变；`L` 表示打印 warn 且 status 不变；`P` 表示 panic。表中没有把 `OrderManager` 的请求阶段校验算进去。

| 当前 status | PlaceRejected | Placed | Amended | AmendRejected | CancelRejected | Canceled |
|---|---|---|---|---|---|---|
| `New` | `→ Rejected` | `→ Live` | `→ Live` | `—` | `—` | `→ Canceled` |
| `Live` | `P` | `L` | `—` | `—` | `—` | `→ Canceled` |
| `Rejected` | `P` | `P` | `P` | `L` | `L` | `P` |
| `Canceled` | `P` | `L` | `L` | `L` | `L` | `L` |
| `Filled` | `P` | `L` | `L` | `L` | `L` | `P` |

处理细节：

- `PlaceRejected` 只在 `New` 下有效，清除 `waiting_place` 并进入 `Rejected`。
- `Placed` 把 `New` 推进到 `Live`，清除 `waiting_place`；在 `Live`、`Canceled`、`Filled` 下是迟到报告。
- `Amended` 在 `New` 下清除 `waiting_place` 和 `waiting_amend` 并进入 `Live`；在 `Live` 下只清除 `waiting_amend`；在终态下清除 `waiting_amend` 并打印迟到 warn。
- `AmendRejected` 清除 `waiting_amend`；订单终态时打印迟到 warn。
- `CancelRejected` 清除 `waiting_cancel`；订单终态时打印迟到 warn。
- `Canceled { origin }` 把 `New`/`Live` 推进到 `Canceled`。`origin = Exchange` 表示交易所主动撤单，不清除在途 cancel 请求；`origin = Request` 表示我们 cancel 请求的回答，清除 `waiting_cancel`，但不影响在途 amend。`New` 下无论来源都清除 `waiting_place`。`Canceled` 下再次收到是迟到报告。
- 订单一旦离开 `New`，place 请求就结束；上表中所有离开 `New` 的分支都清除 `waiting_place`。
- 终态不会清除仍在途的 amend/cancel 请求；只有该请求自己的最终结果才清除对应指针。

### 成交

`OrderNewFill { filled_size }` 是累计成交量。Order 先拒绝非正数或大于 `size` 的值，再按当前 status 处理：

| 当前 status | OrderNewFill | OrderFilled |
|---|---|---|
| `New` | `→ Live`；累计成交量达到 `size` 时 `→ Filled`，清除 `waiting_place` | `→ Filled`，清除 `waiting_place` |
| `Live` | `→ Live`；达到 `size` 时 `→ Filled` | `→ Filled` |
| `Rejected` | `P` | `P` |
| `Canceled` | 累计成交量不增加则 `L`；增加则 `P` | `P` |
| `Filled` | 累计成交量不增加则 `L`；增加则 `P` | `L` |

全成交不结束 cancel/amend 请求，部分成交也不改变它们。终态的重复成交报告保持 status 不变。

## 无效事件与 panic

Order 的无效组合（命令在终态到达、终态后被 Filled/Rejected、非法成交数量、新的成交增加终态订单的累计成交量、对终态订单的预检查拒绝等）都通过 `unexpected` 直接 panic。panic 文案包含原因、输入事件和完整的 `Order` 状态；例如：

```text
unexpected order state: ...; input=...; order=Order { ... }
```

迟到的订单报告只打印 warn，不改 status。所有 ack 在 Order 中都是 no-op；当前 OrderManager 不保存完成历史，无法按请求身份识别请求级的迟到 ack 或已结束请求的重复最终结果。Order 不会检查一个 `ExchangeReport` 是否对应某个已经结束或仍在途的 request。

## InflightRequestManager

`InflightRequestManager` 是一个以 `RequestId` 为键的 newtype，内部只保留仍在途的请求；收到最终结果后请求立刻被移除。它不保留结束历史，OrderManager 也不保存完成历史，因此无法识别请求级的迟到应答；`on_order_update` 对未知订单打印 warn。

`RequestRecord` 保存：

- `client_order_id`：本系统订单号，用来关联 Order。
- `kind`：`Place`、`Amend` 或 `Cancel`。
- `status`：`RequestStatus`。

方法：

- `start(request_id, client_order_id, kind)`：插入 `PendingSent`；同一个 id 已存在时 panic。
- `status(request_id)`：返回在途状态；不存在或已经结束都返回 `None`。
- `get(request_id)`：返回仍在途的请求记录；不存在或已经结束返回 `None`。
- `mark_sent(request_id)`：只允许 `PendingSent → PendingAck`。
- `acknowledge(request_id)`：只允许 `PendingAck → AckReceived`。
- `complete(request_id)`：删除一条在途请求；不存在时 panic。
- `abort(request_id)`：调用 `complete`，单独的名字表示请求是在发出前作废，而不是收到交易所最终结果。

请求状态不变量由这些方法检查，所有 panic 文案都包含 request id 和相关请求记录。`InflightRequestManager` 不生成 `RequestId`，也不做 `ClientOrderId` 到 `RequestId` 的反向索引；这些归 OrderManager。

## 测试

- `order.rs` 的单元测试覆盖策略命令、终态拒绝、本地撤回、预检查拒绝、交易所报告、成交和所有 `L`/`P` 分支。
- `order_request.rs` 的单元测试覆盖请求创建、状态推进、完成/作废和重复/缺失 id 的 panic。

尚未接入网络解析时需要的测试场景和后续实现见 [`plan/order_manager.md`](../plan/order_manager.md)。
