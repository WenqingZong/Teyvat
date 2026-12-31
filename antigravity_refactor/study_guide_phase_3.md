# 批次 3 深度复盘学习资料：盘口状态机、交易所边界 Bug 与订阅路由一致性

> **目的**：复盘批次 3 修复的每一类核心缺陷——现货盘口同步的 4 处结构性漏洞、3 个隐藏在交易所协议里的非 Fail-Fast 真 Bug，以及订阅状态机/连接池/取消安全性问题，并总结对应的 HFT 系统面试考点。

---

## 一、Binance 现货本地盘口重建（`OrderBookState` + `SpotBook`）的 4 个经典错误

### 1. 你原本犯了什么错
1. **`SNAPSHOT_LIMIT = 50` 深度过浅**：对于 BTCUSDT（tick size $0.01），50 档只覆盖 ±$0.50 的价格区间！只要现货价格波动超过 $0.50，买盘或卖盘就会跌出初始快照覆盖区，本地盘口出现**永久性真空断层**或过期的僵尸价位。
2. **`apply_snapshot` 空缓冲假同步 Bug**：当 `self.buffered` 为空时，`for update in &self.buffered` 循环 0 次直接通过，然后设置 `self.synced = true`。这直接违背了 Binance 官方本地盘口重建规范（要求至少有一条 WS diff 与快照序列号重叠，否则根本无法确认快照之后到下一条 WS diff 之间有没有漏包）。
3. **重同步未终止在途旧快照任务**：`resync_spot_books` / `reset_spot_book` 只清空了 `book.state`，没有 `abort()` 断连前已经发出去的旧 `snapshot_task`，也没有代数校验。旧快照晚到后会直接灌进新周期的缓冲区。
4. **缺少 Crossed-Book 校验与定期对账 + `BTreeMap` 节点分散 + 每帧分配 `Vec`**：
   - 如果交易所曾漏推某笔撤单或本地状态漂移导致 `best_bid >= best_ask`（盘口倒挂），系统毫无察觉，持续向策略广播有毒的假套利信号；
   - `BTreeMap<FixedDecimal, FixedDecimal>` 节点散落在堆上，每次更新走树指针；每次 SBE depth diff 还分配两个 `Vec<PriceLevel>`。

### 2. 正确且最简的修复是什么
- **数据结构重写（`crates/market_data_provider/src/order_book_state.rs`）**：
  - 用两个预分配连续有序 `Vec<PriceLevel>` 替换 `BTreeMap`：**最优价放在尾部**（`bids` 按价格升序，`asks` 按价格降序）。
  - 为什么最优价放尾部？因为 95% 以上的盘口增删改都发生在 Top-of-Book 附近！`Vec::insert` / `Vec::remove` 落在尾部附近只需移动极少数连续内存元素（L1 Cache 极度友好），且提取前 10 档只需 `iter().rev().take(10)`。
  - 新增零分配快路径 `apply_synced_update`：在已同步且未对账的 99.999% 稳态帧上，先零分配校验 SBE 迭代器，再直接流式消费迭代器更新 `bids`/`asks`，**零 `Vec` 堆分配**。
- **严格重叠校验与 Crossed-Book 防线**：
  - `apply_snapshot` 强制校验：
    1. `!self.buffered.is_empty()`（否则返回 `NoBufferedUpdates`）；
    2. `last_buffered.last_sequence >= snapshot.sequence`（否则返回 `SnapshotAhead`）；
    3. 覆盖 `snapshot.sequence` 之后的缓冲 diff 连续无缺口（否则返回 `StaleSnapshot`）；
    4. 应用快照与增量后检查 `best_bid < best_ask`，倒挂直接重置并返回 `CrossedBook`。
  - 实时增量更新后同样检查 `best_bid < best_ask`，一旦倒挂立刻 `warn!` 并触发 `reset_spot_book`。
- **`sync_generation` + `abort()` + 错峰单飞影子对账（`crates/market_data_provider/src/exchanges/binance/mod.rs`）**：
  - 初始快照提高到 `SNAPSHOT_LIMIT = 5000`（`endpoint.rs` 权重同步更新为 `250`）。
  - `SpotBook::reset()` 递增 `sync_generation` 并 `abort()` 旧任务；`handle_snapshot_result` 丢弃 `generation` 不匹配的迟到快照。
  - **错峰单飞影子对账（零停机）**：全局最多 1 个品种在后台对账（每品种 10 分钟一轮）。对账期间不中断线上发布，仅把该品种的增量抄送一份到 `reconcile_buffer`；后台 5000 档快照返回后，用临时 `OrderBookState` 复放缓冲增量对齐到同一 `last_sequence`，对比前 10 档（`top_levels_match`）——若发现漂移，直接 `book.state = shadow` 无缝热替换并发布纠正后的盘口！

### 3. HFT 面试高频追问
- **Q：为什么用有序数组且把最优价放在尾部，而不是红黑树/`BTreeMap`？**
  - 现代 CPU 的核心瓶颈是 L2/L3 Cache Miss，不是指令数。`BTreeMap` 每个节点独立堆分配，遍历和二分会触发多次指针追踪；连续 `Vec<PriceLevel>`（每项 16 B，一条 64 B Cache Line 装 4 档）二分查找只有 $\log_2(5000) \approx 12$ 次比较且前几次全命中 L1/L2，而把最优价放尾部让绝大多数修改的 `memmove` 拷贝量只有几十字节。
- **Q：为什么不能拿 REST 快照直接和实时本地盘口比对？**
  - REST 快照对应的是某个历史序列号 $S$，而此时 WS 已经推进到了 $S + k$，直接对比一定会因为时间差产生大量误报。必须记录请求期间的增量，用影子状态机把快照推进到与线上完全一致的序列号 $S + k$ 后再比对。

---

## 二、3 个隐藏在协议边界里的非 Fail-Fast 真 Bug

1. **`instrument_rules.rs` 的 AI 幻觉状态值 `"TRADING_HALT"`**
   - **错在哪**：Binance 现货 `exchangeInfo` 的临时停牌状态叫 `"HALT"` 和 `"BREAK"`，根本不存在 `"TRADING_HALT"`。一旦某个品种临时熔断，原本放行停牌的意图就会失效并直接 `panic`。
   - **修复**：改为 `matches!(status, "TRADING" | "HALT" | "BREAK")`，并补充双状态回归测试。

2. **`kline.rs` 的 ±2.5 分钟四舍五入与空数组 `expect` 崩溃**
   - **错在哪**：
     - `align_to_interval` 把任意时间戳四舍五入到最近的 5 分钟边界（容差高达 ±150 秒！），交易所维护恢复后发出一根短周期残缺 K 线（例如 2 分钟）时，要么被静默篡改时间，要么 `open` 和 `close` 被舍入到同一个点触发 `assert_eq!` 自杀；
     - 新上线品种或测试网空历史返回 `[]` 时，`kline_payloads.last().expect(...)` 直接崩溃。
   - **修复**：彻底废除 `align_to_interval`，改为精确校验 `open % 5m == 0 && (T + 1ms) == open + 5m`，遇到维护残缺 bar 打 `warn!` 跳过；空数组直接返回 `Vec::new()`。

3. **`server/http.rs` 未在 HTTP 入口拦截 `Spot + MarkPrice`**
   - **错在哪**：只在策略配置加载时做了检查，HTTP `/subscribe` 入口没有校验，一旦通过 curl 或任意新客户端发来 `Spot + MarkPrice`，会直接穿透到 `venue_stream::route` 触发 `unreachable!()` 炸毁整个行情服务。
   - **修复**：在 `server/http.rs::validate` 中直接拦截并返回 `400 Bad Request`，`venue_stream::route` 保留 `unreachable!()` 作为最后防线。

---

## 三、订阅状态机、连接池分片与 Cancel-Safe 保活

1. **僵尸订阅（假 `200 OK`）与 Worker 退出竞态（`coordinator.rs` + `worker.rs`）**
   - **错在哪**：
     - `coordinator.rs` 的 `new_held` 写了 `held.contains(topic) || !failures.contains_key(topic)`。如果一个 Worker 崩溃重启后新 Worker 拒绝了原先在 `held` 里的 topic `X`，`coordinator` 依然把 `X` 留在 `new_held` 里；下一次 `/resubscribe` 到达时，`router.rs` 看到 `running && held == target` 直接跳过不发给 Worker，向策略返回**假的 `200 OK`**！
     - `worker.rs` 退出循环后先 `self.connector.disconnect().await` 再 drop `commands`，在优雅关闭 WS 的 2 秒窗口内，`has_stopped()` 仍返回 `false`，新发来的命令会塞进即将死掉的 channel 干等 15 秒超时。
   - **修复**：
     - `coordinator.rs` 删掉 `held.contains(topic) ||`，只把真正安装成功的 `!failures.contains_key(topic)` 记入 `new_held`（减法修复，零额外状态！）；
     - `worker.rs` 在 `self.connector.disconnect().await` 之前显式 `drop(commands);`，让 `has_stopped()` 瞬间生效。

2. **WebSocket 连接分片与出站限速（`endpoint_set.rs` + `binance/mod.rs`）**
   - **错在哪**：单 Endpoint 硬编码 1 条连接，订阅超过 200 个合约流或 1024 个现货流时会被 Binance 拒绝；出站 `SUBSCRIBE`/`UNSUBSCRIBE` 无节流，高频变更会撞上 Spot 5 msg/s 上限被交易所强踢。
   - **修复**：`EndpointSet` 改为每 Endpoint 动态分片（默认 1 个分片走零分配 4 路 `select!` 快路径，超出上限自动开新分片，退订空分片自动回收），并在每条连接上用 `last_request_sent_at` 做轻量化发送节流（Spot 250 ms/帧、Futures 150 ms/帧；新建连接时清零）。

3. **`WebSocketConnection` 取消安全的控制帧回复（`crates/layline/src/websocket/connection.rs`）**
   - **错在哪**：当 `next_message` 在 `select!` 中被外部命令取消时，如果正在 `send(Pong)` / `send(text_pong)` 的 `poll_ready` 阶段被丢弃，`flush_pending` 只能冲刷已经进缓冲的字节，进不去缓冲的 pong 就永久丢失，导致对端误判超时断连。
   - **修复**：在 `WebSocketConnection` 增加 `pending_control_frame: Option<Message>`，发送前暂存、成功后清除；下次进入 `receive()` 时优先补发，彻底实现 cancel-safe。
