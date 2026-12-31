# 批次 4 深度复盘学习资料：热核去阻塞、`SO_BUSY_POLL` 与有界公平批处理

> **目的**：复盘批次 4 中热核 I/O 调度与事件循环的 4 个核心性能/延迟陷阱、最简正确的改造方案，以及 HFT 低延迟网络与事件循环的面试深度考点。

---

## 一、单连接断线重连阻塞整个热核数据通路

### 1. 你原本犯了什么错
- 在 `BinanceConnector::next_event()` 中，只要某一个低优先级或偶发断连的 endpoint（例如 5 分钟 K 线的 `SpotJson`）需要恢复，`restore_due_endpoints()` 就在热核线程里**同步 `.await`**：
  1. TCP 建连 + TLS 握手 + WebSocket 升级（超时最长 10 秒）；
  2. 发送 `SUBSCRIBE` 后死等 `await_response`（超时又是 10 秒）；
  3. 连续失败时甚至还在热核上直接 `.await` Bark 告警 HTTP 请求！
- 在这长达 10–20 秒的时间里，同在一个 `ExchangeWorker` 线程上的 `SpotSbe` 和 `FuturesPublic` **一帧 BBO 都读不出来**，导致整条行情链路发生灾难性的全线停顿（Head-of-Line Blocking）。

### 2. 正确且最简的修复是什么
- **把慢控制面（TCP+TLS+WS 握手 & 手机告警）彻底剥离到 `background_runtime`**（`crates/market_data_provider/src/exchanges/binance/mod.rs`）：
  - `restore_due_endpoints` 标记 `state.restoring = true`，立刻把新建 `WebSocketConnection::connect(...)` spawn 到 `self.background_runtime` 后**直接返回**；
  - 建连完成的结果通过 `reconnect_results` channel 送回热核的 `select!`；
  - 热核收到已建好的连接后，只需非阻塞地 `send_text(SUBSCRIBE)` 并记录 `pending_restore_request = Some((id, deadline))`，然后立刻回到 `next_event()` 继续收包；
  - `SUBSCRIBE` 的应答在正常的 `handle_received()` 中异步匹配确认（超时则由 `expire_restore_requests` 触发退避重连，告警同样 spawn 到 `background_runtime`）。
- **核心收益**：任意单条连接建连卡死、超时或被拒，对其他活跃连接的 BBO/Trade 延迟影响为 **0 微秒**。

---

## 二、`keep_worker_awake` 用户态假忙轮询 vs Linux `SO_BUSY_POLL`

### 1. 你原本犯了什么错
- 在 `worker.rs` 中，为了不让绑核的 Tokio `current_thread` runtime park（进入 `epoll_wait` 睡眠），写了一个常驻任务：
  ```rust
  async fn keep_worker_awake() {
      loop { yield_now().await; }
  }
  ```
  再把 `event_interval` 设为 `1`。
- **问题在哪**：
  1. `yield_now()` 只是在用户态空转 Tokio 任务队列、疯狂反复进出 `epoll_wait(timeout=0)` 系统调用——**每一轮都要付一次完整的用户态 ↔ 内核态上下文切换（受 Spectre/Meltdown KPTI 缓解影响约数百纳秒）**；
  2. 它根本没有让内核去忙轮询网卡 RX 队列！数据包到了依然要等网卡硬件中断（IRQ）+ NAPI softirq 触发后才能被 `epoll_wait(0)` 看到，反而因为频繁系统调用污染了 CPU 分支预测器和指令缓存。

### 2. 正确且最简的修复是什么
- **删除 `keep_worker_awake()`**，删掉无意义的用户态 `yield_now` 空转任务。
- **在绑核行情 TCP socket 上开启真正的 Linux `SO_BUSY_POLL`（`50 µs`）**（`crates/layline/src/websocket/transport.rs` + `client.rs` + `router.rs`）：
  - 当 Tokio 调用 `epoll_wait` 时，内核会在内核态直接调用网卡驱动的 `napi_busy_loop()` 主动轮询 NIC RX Ring，最多持续 50 µs；
  - 在高频突发期间，新包一落入网卡 DMA 环立刻被拉起并拷贝到 socket 缓冲区，**跳过中断唤醒路径与 CPU C-state 睡眠恢复（通常省下 10–30 µs 尾延迟）**；
  - 如果宿主机内核未启用或非 root 无权限，优雅打印一条 `warn!` 并继续运行，绝不影响启动或单元测试。

---

## 三、无界 `preferred_endpoint` 饿死其他连接 + 单消息 `select!` 往返开销

### 1. 你原本犯了什么错
1. **无界 `try_handle_preferred()`**：`BinanceConnector` 为了优化突发，先非阻塞轮询上一次出帧的 endpoint，但**没有连续次数上限**。如果 `FuturesPublic` 遭遇剧烈行情洪峰，每次 `try_handle_preferred()` 都立刻返回 `true`，`next_event()` 会死循环在同一个连接上，彻底饿死 `SpotSbe`、快照结果通道、重连结果通道与心跳定时器。
2. **每条消息进出一次 `select!`**：一帧 Binance SBE `Trades` 可能包含 5–20 笔成交，已经全部解码在 `self.pending` 队列中；原本 `worker.rs` 每消费 1 笔成交就退出 `next_event()`、重新构造并 poll 一次 `select! { commands.recv(), connector.next_event() }`，白白付出多余的异步状态机开销。

### 2. 正确且最简的修复是什么
1. **有界公平配额（`MAX_PREFERRED_STREAK = 16`）**：
   - 记录 `preferred_streak`；连续从同一连接处理满 16 帧后强制清零并返回 `false`，回到主 `select!` 公平服务所有其他连接、后台通道与定时器。
2. **批量直通发布（`ExchangeConnector::try_next_event` + `MAX_EVENTS_PER_BATCH = 32`）**：
   - 在 `ExchangeConnector` 增加 1 行默认方法 `try_next_event(&mut self) -> Option<MarketData>`（`BinanceConnector` 实现为 `self.pending.pop_front()`）；
   - `ExchangeWorker::run` 收到 `next_event()` 后，连续把 `try_next_event()` 里已经就绪的同一批消息（最多 32 条）直接写进全局 SPMC Seqlock Ring，再回到 `select!` 检查控制命令，既消除同帧多余的 `select!` 开销，又保证控制命令不被饿死。

---

## 四、HFT 面试高频追问

- **Q：`SO_BUSY_POLL` 生效需要哪些内核条件？什么时候应该用它，什么时候必须用内核旁路（DPDK / Solarflare `ef_vi` / `AF_XDP`）？**
  - `SO_BUSY_POLL` 需要网卡驱动支持 `ndo_busy_poll`（主流 Intel ixgbe/ice、Mellanox mlx5、AWS ENA 均支持），且系统参数 `net.core.busy_poll` / `net.core.busy_read` 生效（或进程拥有 `CAP_NET_ADMIN`）；它能把内核网络栈的尾延迟从 ~30–50 µs 压到 ~8–15 µs，同时保留标准 Linux TCP/TLS 栈的全部生态；
  - 若需要进一步压到 **1–3 µs**（直连交易所裸机托管做市/套利），则必须绕过内核协议栈（`ef_vi` / OpenOnload / DPDK + 用户态 TCP/TLS），因为 `recvmsg` 系统调用与内核 `sk_buff` 分配本身就占掉了几微秒。
- **Q：事件循环里如何平衡“突发吞吐 / 缓存局部性”与“多连接公平性 / 控制面响应”？**
  - 经典做法就是**两级有界配额（Bounded Quantum）**：
    1. 传输层同一连接连续处理不超过 $K$ 帧（本系统取 16）后强制轮转；
    2. 分发层单批连续发布不超过 $B$ 条已解码事件（本系统取 32）后检查控制面命令与低频连接。
  - 这样既吃满突发时的 L1 指令/数据缓存局部性，又从数学上封死了饥饿（Starvation）的可能。
