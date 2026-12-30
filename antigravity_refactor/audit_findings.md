# 审计发现与决策归档（`layline` + `market_data_provider`）

本文档记录对 `layline` 与 `market_data_provider` 的全部审计发现及用户确认后的最终决策。

## 一、 致命正确性、内存安全（UB）与业务 Bug

### 1. 共享内存跨进程 `&[u8]` UB、`SIGBUS` 风险与缺少排他锁
- **位置**：`crates/layline/src/shared_memory/writer.rs`、`reader.rs`、`ring_format.rs`
- **问题**：
  1. `Mmap::as_ref()` 构造覆盖 8 MiB 共享内存的 `&[u8]`，而另一进程通过 `MAP_SHARED` 并发修改同一物理页，违背 Rust/LLVM `&[u8]` 不可变假设（`readonly` / `noalias`），且 Overrun 套圈时并发非原子读写构成 Data Race UB。
  2. `file.set_len`（`ftruncate`）在 `tmpfs` 上不分配物理页，`/dev/shm` 空间不足时热路径触页直接 `SIGBUS` 硬崩溃，跳过 panic hook 与日志刷盘。
  3. Writer 未加 `flock(LOCK_EX | LOCK_NB)` 排他锁，无法阻止多写者损坏共享内存。
- **决策（已同意，批次 1 实施）**：
  - 废除 `memmap2` 的 `&[u8]` 映射与 `bcast`，改用 `libc::mmap(MAP_SHARED | MAP_POPULATE)` 裸指针 + `libc::posix_fallocate` + Writer `flock(LOCK_EX | LOCK_NB)`。
  - 槽位载荷全部按 8 字节对齐通过 `AtomicU64`（`Ordering::Relaxed`）字块读写，彻底消除并发套圈 Data Race UB。
  - 删除人工维护的 `FORMAT_VERSION`，改用 Header 中编译期自动计算的 `layout_fingerprint: u64`（含 `size_of::<T>()`、`align_of::<T>()`、`Currency::COUNT`、`MarketDataType`），不匹配时 Writer 自动重置 Ring。

### 2. 错用 `CLOCK_REALTIME`（`SystemTime::now()`）做单调性 `assert!`
- **位置**：`crates/layline/src/time.rs`、`crates/layline/src/types/latency_metric.rs`、`src/bin/latency_analyzer.rs`
- **问题**：`CLOCK_REALTIME` 非单调，NTP 微调或跨核 TSC 偏斜会导致 `assert!(t2 >= t1)` 炸毁进程；每条消息调用 6+ 次 `clock_gettime`，SBE 多笔成交循环内逐笔调用。
- **决策（已同意，批次 2 实施）**：
  - 全链路内部阶段计时切换到 `CLOCK_MONOTONIC`；删掉 `LatencyMetric` 中所有时间戳单调性 `assert!`。
  - 在 `recvmsg` 返回边界一次性采集 `(realtime, monotonic)` 计算 `provider_wait = realtime.saturating_sub(kernel_realtime)`；SBE 多笔成交同帧共享一次解析时间戳。

### 3. `Currency` 字母序枚举无显式判别值
- **位置**：`crates/layline/src/types/currency.rs`
- **问题**：字母序插入新币种会移动后续变体的二进制判别值。
- **决策（用户保留）**：
  - 保留字母序 `enum Currency`，现阶段采用全量重启部署。
  - 配合批次 1 的 Ring Header 自动 `layout_fingerprint`（包含 `Currency::COUNT` 与结构体布局），防止未清理 `/dev/shm` 时的 ABI 错位。

### 4. Binance 现货盘口同步 4 处缺陷
- **位置**：`crates/market_data_provider/src/exchanges/binance/spot_depth.rs`、`order_book_state.rs`、`exchanges/binance/mod.rs`
- **问题**：
  1. `SNAPSHOT_LIMIT = 50` 仅覆盖 BTC $0.50 深度，价格移动后盘口出现永久性真空断层。
  2. `apply_snapshot` 在 `buffered` 为空时直接通过并标记 `synced = true`，未满足 Binance 官方重叠校验。
  3. `resync_spot_books` 未 `abort()` 断连前在途的 `snapshot_task`，旧快照返回后会污染空缓冲。
  4. 缺少 `best_bid < best_ask` Crossed-Book 校验与定期快照对账。
- **决策（已同意，批次 3 实施）**：
  - 初始快照改为 `limit=5000`（权重 250），加入每品种 10 分钟错峰单飞后台快照对账（同时最多 1 个后台对账在飞）。
  - 强制要求至少一条 WS diff 与快照重叠才可同步；重同步 `abort()` 旧任务并加 `sync_generation`；增加 `best_bid < best_ask` 校验，倒挂时告警并重同步。

### 5. Fail-Fast 边界划分（保留项 vs 必须修复的 3 个真 Bug）
- **保留 Fail-Fast `panic`（开发期有意取舍，不改）**：
  - `message.rs` 未知 JSON 帧 `panic`；
  - `rest.rs` 收到 429 `panic`（**但须在批次 2 修复 `rate_limit/mod.rs` 中 `assert!(weight < capacity)` 误杀 `weight == capacity` 的 Bug**）；
  - `binance/mod.rs` 首次订阅连接失败 `connect_or_panic`。
- **必须修复的 3 个真 Bug（批次 3 实施）**：
  1. `instrument_rules.rs`：将 AI 幻觉出的 `"TRADING_HALT"` 修正为 Binance 真实的 `"HALT"` / `"BREAK"`（与注释本意一致）。
  2. `kline.rs`：废除 ±2.5 分钟 `align_to_interval` 错误四舍五入（防止盘中恢复交易 bar 的 `open` 被舍入成 `close` 自爆），合法空历史 `[]` 返回空 `Vec` 而不 `.last().expect()` 崩溃。
  3. `server/http.rs`：在 HTTP `validate()` 入口拒绝 `Spot + MarkPrice` 返回 `400 Bad Request`（`venue_stream::route` 内部的 `unreachable!()` 保留作为二次防线）。

---

## 二、 HFT 核心架构与性能硬伤

### 6. 每策略独立 Ring 伪广播 + 热路径堆分配 `AlignedVec` + `rkyv` 四次拷贝 + 736B 大枚举传值
- **位置**：`crates/layline/src/shared_memory/`、`crates/market_data_provider/src/exchanges/worker.rs`、`crates/layline/src/types/market_data.rs`
- **问题**：用 SPMC 库 `bcast` 却给每策略复制独立 8 MiB 文件，写端每条消息 `rkyv::to_bytes` 堆分配 `AlignedVec` 并按随机 `HashMap` 顺序多份拷贝；读端每次栈清零 1024B、`bytecheck` 全量反序列化并按值传 736B `MarketData`。
- **决策（已同意，批次 1 实施）**：
  - 改为全局 SPMC 定长槽 Seqlock Ring（路径 `{root}/{exchange}/{SPOT|PERP}/{market_data_type}.dat`），写端 $O(1)$ 写一次，零堆分配，零 `rkyv`/`bcast`。
  - 读端 `PROT_READ` 只读映射 + 本地按订阅 `Instrument` $O(1)$ 过滤 + 按确定性优先级有界公平轮询，回调传引用 `&MarketData`（或类型化载荷），在读出槽位瞬间打接收时间戳。

### 7. 热路径使用 128 位 `rust_decimal::Decimal` + `BTreeMap<Decimal, Decimal>`
- **位置**：`crates/layline/src/types/`、`order_book_state.rs`、`sbe.rs`、`message.rs`
- **问题**：`Decimal` 占 16 字节且每次 `<` 比较需 96 位软件缩放对齐；`BTreeMap` 节点堆分散导致 Cache Miss。
- **决策（已同意，批次 1 + 批次 3 实施）**：
  - 批次 1：新增 `FixedDecimal(i64)`（$10^{-8}$ 固定十进制缩放，范围 ±922 亿，无损解析校验、超限或超 8 位非零小数直接报错/Fail-Fast，VWAP 乘加用 `i128`），替换线上行情类型中的 `Decimal`，`strategy` 核心下单层无需重写。
  - 批次 3：`OrderBookState` 用连续有序 `Vec<PriceLevel>` 替换 `BTreeMap`。

### 8. 热核线程模型阻塞与低效轮询
- **位置**：`crates/market_data_provider/src/exchanges/worker.rs`、`exchanges/binance/mod.rs`
- **问题**：`SetTopics`（文件 I/O、Gnosis HTTP、TCP+TLS 握手、`SUBSCRIBE` 应答等待）与单连接 `restore_due_endpoints` 阻塞整个热核长达 10~20 秒；`keep_worker_awake` + `event_interval(1)` 空转狂刷 `epoll_wait(0)` 且无 `SO_BUSY_POLL`；每条消息走 `select!` + `strategies.retain`；`try_handle_preferred` 无连续帧数上限导致其他连接饿死。
- **决策（已同意，批次 4 实施）**：
  - 控制面（Gnosis、TCP+TLS、SHM 文件初始化、订阅应答）彻底剥离出热核数据通路，单连接重连绝不阻塞其他活跃连接。
  - 废除 `keep_worker_awake` 与每条消息 `strategies.retain`，开启 `SO_BUSY_POLL`，实现带公平配额（Quantum 16~32 帧）的批量排空循环，SBE 多笔成交整帧连续发布。

### 9. TCP `SO_TIMESTAMPING` 语义、冗余 `Arc<TransportTimes>` 与基准探针缺陷
- **位置**：`crates/layline/src/websocket/transport.rs`、`client.rs`、`src/bin/latency_baseline.rs`、`src/bin/latency_analyzer.rs`
- **问题**：粘包读取时内核覆盖为最后一个 `skb` 时间戳（隐藏队头排队延迟）；文档与代码缺失兜底描述矛盾；单线程使用 `Arc<TransportTimes>` 双 `AtomicU64`；手搓 `cmsghdr` 未检 `MSG_CTRUNC`；`latency_baseline.rs` 复制粘贴 160 行 `unsafe` 且漏开 `TCP_NODELAY`；`latency_analyzer` 单条负样本丢弃整窗 `network` 分位数。
- **决策（已同意，批次 2 实施）**：全部修正并同步更新文档。

---

## 三、 协议状态机与工程基础设施

### 10. `Coordinator` + `ExchangeRouter` 僵尸订阅与 Worker 退出竞态
- **位置**：`crates/market_data_provider/src/server/coordinator.rs`、`exchanges/router.rs`、`exchanges/worker.rs`
- **问题**：`coordinator.rs` 保留新 Worker 拒绝的旧 `held` topic，导致后续 `/resubscribe` 命中 `router.rs` `if running && held == target { continue; }` 返回假 `200 OK`；Worker `break` 后 `disconnect().await` 期间 `commands` 未关闭导致竞态。
- **决策（已同意，批次 3 实施）**：修复状态一致性，Worker 退出前立刻关闭命令接收端。

### 11. Binance 连接上限、发包限速与 `Keepalive::Text` 取消安全性
- **位置**：`crates/market_data_provider/src/exchanges/websocket/endpoint_set.rs`、`crates/layline/src/websocket/connection.rs`
- **问题**：单连接硬编码无法突破 Futures 200 streams / Spot 1024 streams 上限；缺少出站 WS 帧限速（Spot 5 msg/s）；`Keepalive::Text` 的 `pong` 在 `poll_ready` 取消时会丢包。
- **决策（已同意，批次 3 实施）**：实现连接池分片、出站帧限速及 cancel-safe pong 队列。

### 12. `process_metrics` 全内核 `NETLINK_SOCK_DIAG` 扫描
- **位置**：`crates/layline/src/process_metrics/tcp_sockets.rs`、`process_reader.rs`
- **问题**：每 10 秒全表 Dump 内核 `ehash` 耗时 1~3 ms 并争抢内核锁。
- **决策（已同意，批次 2 实施）**：改用本进程 `/proc/self/fd` 直接 `getsockopt(fd, IPPROTO_TCP, TCP_INFO)`，移除 3 个 `netlink-*` 依赖。

### 13. `layline` 工程清理（暂不拆分 crate）
- **决策（已同意，批次 2 实施）**：
  - 暂不拆分 `layline` crate；
  - 将 `testing` / `websocket::testing` 隔离出生产 Release 构建（`#[cfg(any(test, feature = "testing"))]`，仅在 `[dev-dependencies]` 开启）；
  - 修复 `build.rs` 带斜杠分支引用监听、`SecretBox::init_with_mut` 栈拷贝残留、`noise.rs` 64 KiB 过度分配、`celestia` 连接超时、`affinity` 无 NUMA sysfs 兼容与尽早绑核；
  - 热路径解析错误逐步替换为零分配 `Copy` 错误枚举（批次 1/3 随改动落实）。
