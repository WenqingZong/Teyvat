# 订单状态机与请求模型计划

状态：设计阶段，尚未实现。

本文定义订单操作（place、amend、cancel）下订单状态、请求生命周期、策略/风控/交易所输入如何作用于它们，以及哪些组合属于迟到、无效或本地拒绝。策略内容、仓位和头寸流、交易所连接与传输层实现不在本文范围。所有订单操作逐个处理，不使用 batch。

## 1. 命名

订单操作统一使用动词：`Place`、`Cancel`、`Amend`；请求称为 place request、cancel request、amend request，状态和事件中的“取消”统一拼写为 `Canceled`。

- 中间确认：`PlaceAcked`、`CancelAcked`、`AmendAcked`。
- 拒绝：`PlaceRejected`、`CancelRejected`、`AmendRejected`。
- 最终接受：`Placed`、`Canceled`、`Amended`。
- 风控和交易所可能使用同名拒绝消息，由来源区分。

## 2. 数据模型

`OrderStatus` 只有五个值：

| 状态 | 含义 | 终态 |
|---|---|---|
| `New` | 策略已创建订单，交易所尚未确认接受该订单 | 否 |
| `Live` | 交易所已接受订单，剩余数量仍可能挂在订单簿或已经部分成交 | 否 |
| `Rejected` | place 被风控或交易所拒绝，订单没有建立 | 是 |
| `Canceled` | 订单被交易所撤销，或策略在发送前撤回；可以带有部分成交 | 是 |
| `Filled` | 订单已经全部成交 | 是 |

允许的状态转移只有：

- `New → Live`、`New → Rejected`、`New → Canceled`、`New → Filled`；
- `Live → Canceled`、`Live → Filled`；
- `Rejected`、`Canceled`、`Filled` 不再离开。

不存在 `Live → Rejected`。部分成交不是单独的状态，由 `filled_size` 表示；`Live` 包含部分成交的订单。交易所主动撤单和策略在发送前撤回未发出的 place 请求都以 `Canceled` 为终态，终态原因需要由导致终态的事件或独立字段保留，不能从状态名推断。

`Order` 包含订单身份和条款（instrument、side、price、size、post_only、reduce_only、order_id、client_order_id）、进度（status、filled_size）、策略意图（desired_state），以及三个在途请求指针：`waiting_place`、`waiting_cancel`、`waiting_amend`。

`desired_state` 只有 `Live` 和 `Canceled`，它不是订单状态机中的状态；转换见第 8 节。

每个策略维护一个 RequestManager，保存每个 `RequestId` 对应的请求。`RequestStatus` 有三个值：`PendingSent`、`PendingAck`、`AckReceived`。请求收到最终结果后结束并移出在途表；不要求为最终结果另设 RequestStatus。`waiting_place`、`waiting_cancel`、`waiting_amend` 分别指向当前唯一的对应类型请求。

## 3. 请求生命周期

请求的状态按以下规则推进：

1. 请求建立后处于 `PendingSent`；发送完成后进入 `PendingAck`。
2. 只改变请求进度的确认消息把请求推进到 `AckReceived`，不清除 `waiting_*`，也不改变订单状态。
3. 最终结果可以没有中间确认，也可以在 `AckReceived` 之后到达。最终结果到达后请求结束，清除对应的 `waiting_*`。请求已经结束后再收到同类型消息是无效事件，最终结果之后迟到的 ack 也是无效事件。
4. 请求仍在 `PendingSent` 时收到交易所响应是无效事件。风控结果只对仍处于 `PendingSent` 的请求有效；已经发出的请求不能再被风控拒绝。
5. 同一个订单可以同时存在 place、cancel、amend 请求，但每种类型最多一个。已有 amend 在途时，第二次 amend 被本地拒绝。`desired_state = Canceled` 后不再接受新的 amend。

请求的结束方式：

- **place request**：订单一旦离开 `New`，place 请求就结束，清除 `waiting_place`。交易所事实（`Placed`、成交、成功的 amend、撤销）证明订单已存在时，也结束 place 请求。此后 `waiting_place` 不会再出现；除下文允许的幂等成功报告外，任何 place 请求结果都是无效事件。place 请求也可以在策略撤回未发出的订单时本地结束。
- **amend request**：只由 `Amended`、`AmendRejected`，或未发出时的风控拒绝结束。
- **cancel request**：只由 `Canceled`（当它是该 cancel 请求的回答时）、`CancelRejected`，或未发出时的风控拒绝结束。
- **订单进入终态不结束也不清除任何仍在途的 amend/cancel 请求**。请求保持自己的生命周期；终态订单可以同时有 amend 或 cancel 请求在途。全成交不结束 cancel/amend 请求，部分成交也不结束它们。

交易所主动撤单和 cancel 请求的最终回答都可能产生 `Canceled`。事件必须能够区分来源，或带有对应的 `RequestId`：主动撤单不需要在途 cancel 请求，cancel 请求的回答必须有匹配的在途请求，否则是无效事件。

同一结果可能经 HTTP 和 WS 各报告一次。已经由订单状态证明的成功结果再次上报按迟到处理：`Live`、`Filled` 或 `Canceled` 状态下的 `Placed`，以及 `Canceled` 状态下的 `Canceled`；成交事实的重复报告同理。其它请求结果在没有对应在途请求时都是无效事件。

策略要求 Cancel 时：

- 若 place 请求确定尚未发出，且没有其他未结束请求，则不发 place，关闭这个未发出的 place 请求，订单直接 `New → Canceled`，同时把 `desired_state` 设为 `Canceled`。这是策略命令直接改变订单状态的唯一情况，终态原因记为未发送即撤回。
- 若 place 请求已经发出，或还有其他未结束请求，则订单状态不变，只把 `desired_state` 设为 `Canceled`，由交易所流程撤单。
- `desired_state = Canceled` 且订单仍为 `New` 或 `Live` 时，若没有在途 cancel 请求，则建立新的 cancel 请求。cancel 请求被拒绝只结束这次尝试，不改变 `desired_state`；仍在非终态时继续按撤单意图处理。cancel 可以在 place 确认之前发出；交易所先处理 cancel、返回订单不存在时，这次 cancel 请求结束，协调器会在 `desired_state` 仍为 `Canceled` 且订单未终态时重试。

## 4. 并发模型

同一订单上的策略命令、风控结果、交易所确认和订单事实在一个串行化点依次应用。不同订单可以并行处理。

“同一订单顺序执行”指状态变更和事件处理串行，不要求等待一个网络请求的响应后才能发下一个请求。HTTP 请求作为 async task 发起，task 创建后立即返回，响应作为后续事件回报；WS 的请求和响应也作为事件处理。因此 HTTP 和 WS 在系统内部没有区别，多个请求可以同时在途，响应和交易所回报可以任意交错到达。事件处理必须依据处理当时的订单和请求状态，不能依赖发送顺序或响应顺序。

同一订单的任意两个甚至三个不同类型的操作可以同时在途；一个 amend 在途时拒绝第二个 amend。`desired_state = Canceled` 后不再接受新的 amend。撤单在准入和协调上优先于 amend，但这不改变已经发出的 amend 请求；交易所对并发请求的实际处理顺序不受本地优先级控制。

## 5. 事件与订单事实的单调性

交易所消息优先使用交易所提供的 update id 或订单版本判断新旧。交易所不提供时，至少使用可单调验证的字段，例如累计成交量：`filled_size` 只能按累计成交量前进，不能把每条成交通知当作增量重复相加，也不能下降。终态不可逆转。

交易所消息可以携带订单快照。快照的版本比本地新时，先应用快照：更新价格、数量、成交量和状态，可以把 `New` 推进到 `Live` 或终态。终态不会被消息或快照改回非终态；两份更新的订单事实给出不同终态，或较新的事实企图增加已经终态订单的累计成交量，是无效事件，不进行核对，直接 panic。

由订单事实证明 place 成功后，place 请求结束。`Live`、`Filled`、`Canceled` 下再次收到 `Placed` 是重复报告，按迟到处理；`Rejected` 下收到 `Placed` 是无效事件。`Canceled` 下再次收到 `Canceled` 是重复报告，`Filled` 或 `Rejected` 下收到 `Canceled` 是无效事件。

## 6. 迟到、无效与本地拒绝

下文用三种标记：

- **`L`（迟到）**：请求或订单事实仍与当前状态相容，但已经不能再改变订单状态。打印 warn；`Order.status` 不变，请求仍按自己的生命周期推进（确认进入 `AckReceived`，最终结果结束请求）。例如 `Filled` 订单仍有 cancel 请求在途时收到 `CancelAcked`，以及 `Live`、`Filled`、`Canceled` 订单收到重复的 `Placed`。
- **`P`（无效）**：这个组合在不变量下不可能出现，意味着代码或协议处理有错误。打印 error 并立即 panic，不修改任何状态；不通过核对或事后修复继续运行。
- **`R`（本地拒绝）**：策略命令不满足准入条件时的正常拒绝，例如已有 amend 时再次 amend，或 `desired_state = Canceled` 后再次 amend。返回错误，不 panic。
- **`—`**：正常消息，不改变订单状态。request 的处理按第 3 节继续。

以下情况一律是 `P`：

- 无对应在途请求，或请求阶段不匹配，却收到该请求的确认、拒绝或最终结果；允许的幂等成功重复报告除外。
- 订单已终态，却收到风控拒绝。
- 订单已终态，却收到策略命令。
- 请求成功的语义与当前订单终态矛盾，例如 `Rejected` 后的 `Amended`、`Filled` 后的取消成功。
- `Live`、`Filled`、`Canceled` 下收到 `PlaceRejected`。
- 订单事实与终态矛盾，或较新的订单事实试图倒退订单状态或增加终态成交。

## 7. 状态转移表

表中列出消息对 `Order.status` 的作用。输入为交易所消息时，若它携带更新的订单快照，先按快照更新，再应用消息自身的转移；快照可以把 `New` 带到 `Live` 或终态。表中没有列出的请求推进、`waiting_*` 清理和请求拒绝等规则按第 3 节执行。

### 7.1 策略命令

`Amend` 的准入条件是 `desired_state = Live` 且没有 `waiting_amend`；不满足时是 `R`。终态下策略命令是 `P`，不建立请求。

| 当前 status | Amend | Cancel |
|---|---|---|
| `New` | 准入条件满足则 `—`（建立 amend 请求）；否则 `R` | place 请求确定未发出且没有其他未结束请求：`→ Canceled`（本地撤回，关闭未发出的 place 请求）；否则 `—`（`desired_state` 设为 `Canceled`） |
| `Live` | 准入条件满足则 `—`；否则 `R` | `—`（`desired_state` 设为 `Canceled`） |
| `Rejected` | `P` | `P` |
| `Canceled` | `P` | `P` |
| `Filled` | `P` | `P` |

### 7.2 风控消息

每个格子都要求对应请求仍处于 `PendingSent`；不满足时是 `P`。终态下收到任何风控拒绝都是 `P`。

| 当前 status | PlaceRejected | AmendRejected | CancelRejected |
|---|---|---|---|
| `New` | `→ Rejected` | `—` | `—` |
| `Live` | `P` | `—` | `—` |
| `Rejected` | `P` | `P` | `P` |
| `Canceled` | `P` | `P` | `P` |
| `Filled` | `P` | `P` | `P` |

### 7.3 交易所的确认、拒绝与最终接受

除幂等成功重复报告外，每个格子都要求存在匹配的未结束请求且请求阶段合法；不满足时是 `P`。幂等成功重复报告不要求在途请求：`Placed` 在 `Live`、`Filled`、`Canceled` 下为 `L`。`Amend` 和 `Cancel` 的结果在订单终态下仍按当前 status 和对应在途请求判断。

| 当前 status | PlaceAcked | PlaceRejected | Placed | AmendAcked | AmendRejected | Amended | CancelAcked | CancelRejected |
|---|---|---|---|---|---|---|---|---|
| `New` | `—` | `→ Rejected` | `→ Live` | `—` | `—` | `→ Live` | `—` | `—` |
| `Live` | `L` | `P` | `L` | `—` | `—` | `—` | `—` | `—` |
| `Rejected` | `P` | `P` | `P` | `L` | `L` | `P` | `L` | `L` |
| `Canceled` | `P` | `P` | `L` | `L` | `L` | `L` | `L` | `L` |
| `Filled` | `P` | `P` | `L` | `L` | `L` | `L` | `L` | `L` |

### 7.4 交易所的订单事实

订单事实不要求存在对应的请求。成交按累计成交量应用；终态的重复事实按迟到处理，带来新成交或相反终态的事实是 `P`。

| 当前 status | OrderNewFill | OrderFilled | Canceled |
|---|---|---|---|
| `New` | `→ Live`；累计成交达到 `size` 时 `→ Filled` | `→ Filled` | `→ Canceled` |
| `Live` | `→ Live`；累计成交达到 `size` 时 `→ Filled` | `→ Filled` | `→ Canceled` |
| `Rejected` | `P` | `P` | `P` |
| `Canceled` | 已包含在最终快照中则 `L`；增加成交量则 `P` | `P` | `L` |
| `Filled` | 重复报告则 `L`；增加成交量则 `P` | `L` | `P` |

`Canceled` 在 `New`、`Live` 下可以是交易所主动撤单，也可以是匹配的在途 cancel 请求的最终结果；它进入 `Canceled` 状态。`Canceled` 下再次收到是重复报告，按迟到处理。

## 8. desired_state

`desired_state` 不是状态机中的状态，只记录策略当前可执行的意图：

- 订单创建时为 `Live`。
- 在 `New` 或 `Live` 下收到策略 `Cancel`，变为 `Canceled`；本地撤回未发出的订单时同步设为 `Canceled`。重复的 Cancel 命令幂等。
- 一旦变成 `Canceled`，不再回到 `Live`。
- 策略命令以外没有任何写入者：风控消息、交易所消息、请求成功或失败、订单实际进入终态都不改变它。
- 终态后策略命令是 `P`，`desired_state` 不再驱动新请求；已经存在且未结束的请求继续走自己的生命周期。
- 策略 `Amend` 只在 `desired_state = Live` 且没有在途 amend 时接受。`desired_state = Canceled` 后不再接受新的 amend，已经发出的 amend 不受影响。
- 订单被交易所主动撤销或全部成交时，`desired_state` 仍保留策略原来的意图。`desired_state = Canceled` 而实际状态为 `Filled` 或 `Rejected` 是正常情况，不要求两者一致。
