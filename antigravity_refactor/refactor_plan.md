# 4 批次正交重构执行计划与验收标准

每个批次设计为独立可编译、测试全绿、可逐行 Review 的完整里程碑。

---

## 批次 1：`FixedDecimal(i64)` 定点数 + 无 UB 全局 SPMC 定长槽 Seqlock Ring

### 目标与设计契约
1. **定点数 `layline::types::FixedDecimal`**（`crates/layline/src/types/fixed_decimal.rs`）：
   - `#[repr(transparent)] #[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)] pub struct FixedDecimal(i64);`
   - 常量：`SCALE: i64 = 100_000_000`（$10^8$，8 位小数），`ZERO`、`ONE`。
   - 无损解析与构造：
     - `from_raw(raw: i64) -> Self` / `raw(self) -> i64`
     - `from_mantissa_exponent(mantissa: i64, exponent: i8) -> Result<Self, FixedDecimalError>`（严格检查，若有效小数超过 8 位或溢出 `i64` 返回 `Err`，绝不静默截断）
     - `from_str_exact(text: &str) -> Result<Self, FixedDecimalError>`（零堆分配 ASCII 扫描器，支持负号、小数点、尾部多余 0；超过 8 位非零小数或溢出 `i64` 报错）
     - `FromStr`、`Display`、`TryFrom<Decimal>`、`to_decimal(self) -> Decimal`
     - `Serialize` / `Deserialize`（按字符串序列化与 `rust_decimal::serde::str` 保持 JSON 兼容，用于 `KlineHistoryBar` 等 API）
     - `checked_add` / `checked_sub` / `is_zero` / `is_positive` 等基础方法。
   - `VolumeWeightedAveragePrice`（`crates/market_data_provider/src/aggregation.rs`）改用 `i128` 累加 `notional_scaled_16` 与 `size_scaled_8`，输出 `Option<FixedDecimal>`（四舍五入到最近 $10^{-8}$）。
2. **`#[repr(C)]` 线上行情类型**（`crates/layline/src/types/`）：
   - `Exchange`（`#[repr(u8)]`）、`UnderlyingType`（`#[repr(u8)]`）、`Side`（`#[repr(u8)]`）、`Currency`（`#[repr(u16)]` + `strum::EnumCount`）、`Instrument`（`#[repr(C)]`）、`LatencyMetric`（`#[repr(C)]`）。
   - `Bbo`、`Trade`、`PriceLevel`、`OrderBook`、`Price`、`Kline` 全部标记 `#[repr(C)]`，价格/数量字段改为 `FixedDecimal`。
   - 删除 `rkyv_decimal.rs`，从 `Cargo.toml` / `layline` / `market_data_provider` 移除 `rkyv`、`bcast`、`memmap2` 依赖（确保 `cargo shear` 零未使用依赖）。
3. **无 UB 全局 SPMC 定长槽 Seqlock Ring**（`crates/layline/src/shared_memory/`）：
   - **路径**：`RingKey::file_path(&self, root_directory: &Path) -> PathBuf` 改为全局路径 `{root}/{exchange}/{SPOT|PERP}/{market_data_type}.dat`（去掉 `strategy_name` 目录层级）。
   - **文件布局（`ring_format.rs`）**：
     - Header（占 2 条 64B Cache Line = 128B）：
       - `magic: [u8; 8]`（`b"MDPRING1"`）
       - `layout_fingerprint: u64`（编译期 `const fn` 混合 `market_data_type as u8`、`size_of::<T>()`、`align_of::<T>()`、`slot_stride`、`slot_count`、`Currency::COUNT`）
       - `slot_stride: u32`、`slot_count: u32`（2 的幂，按总容量 ~8 MiB 计算，如 128B 槽 = 65536 槽，256B 槽 = 32768 槽，512B 槽 = 16384 槽）
       - `epoch: AtomicU64`（Writer 每次重置递增，与只读元数据同在第 1 条 Cache Line）
       - 第 2 条 Cache Line（offset 64）：`published_sequence: AtomicU64`（最新已发布序号，0 表示空，第 1 条消息序号为 1）。
     - Slots 区（offset 128 起，每槽按 Cache Line 对齐）：
       - 槽首 8 字节：`version: AtomicU64`（初始 0；写入中置为 `seq * 2 - 1` 奇数；写完置为 `seq * 2` 偶数）。
       - 槽内载荷区：`(slot_stride - 8)` 字节，按 8 字节对齐，读写全程通过 `*const AtomicU64` / `*mut AtomicU64` 执行 `Ordering::Relaxed` 字块拷贝，绝不构造 `&[u8]` 或 `&mut [u8]` 指向共享内存。
   - **OS 内存安全**：
     - Writer 打开：创建父目录 → `OpenOptions` → 持有 `File` 并执行 `libc::flock(fd, LOCK_EX | LOCK_NB)`（失败返回错误）→ `posix_fallocate` 预分配完整文件物理页 → `libc::mmap(PROT_READ | PROT_WRITE, MAP_SHARED | MAP_POPULATE)`。
     - 若文件已存在且 Header `magic` 与 `layout_fingerprint` 匹配，则接续 `published_sequence`（保留独立重启能力）；否则重置 Header 并递增 `epoch`。
     - Reader 打开：只读打开 → 校验文件大小 → `libc::mmap(PROT_READ, MAP_SHARED | MAP_POPULATE)` → 校验 `magic` 与 `layout_fingerprint` → 记录 `epoch`，从当前 `published_sequence + 1` 开始轮询。
   - **读端 `MarketDataReader`**：
     - 内部按固定优先级排序 Ring（`BBO > OrderBook > Trade > AggregateTrade > MarkPrice > IndexPrice > Kline`）。
     - 每个 `RingReader` 保存该策略在此 Ring 上订阅的 `HashSet<Instrument>`（或紧凑查找表），过滤掉其他策略订阅的无关品种。
     - 单次 `poll` 对每个 Ring 设定批处理上限（如 `MAX_MESSAGES_PER_RING_POLL = 64`），防止高吞吐 Trade 饿死 BBO。
     - 在槽位 seqlock 校验通过后、调用回调前立刻打接收时间戳；回调签名改为 `FnMut(&MarketData, NonZeroU64)` 消除按值拷贝 400+ 字节枚举。
     - 检测到 `Overrun`（`version != expected * 2` 且 `version > expected * 2`）或 `epoch` 变化时记录 `warn!` 并重置到最新 `published_sequence + 1`。
4. **写端 `ExchangeWorker` 与下游适配**：
   - `ExchangeWorker` 不再按 `StrategyName` 维护多份 Writer，改为维护全局 `HashMap<RingKey, MarketDataWriter>`（或按有效的 `(UnderlyingType, MarketDataType)` 组合索引的 13 槽数组 `Option<MarketDataWriter>`，现货没有 `MarkPrice`）+ `HashMap<StrategyName, HashSet<Topic>>`（仅用于引用计数与退订判断）。
   - `publish` 零堆分配、零 `HashMap` 遍历，按 `RingKey` 直接 $O(1)$ 写入唯一对应 Ring。
   - 适配 `crates/strategy`（`poller_hot_core.rs`、`strategy_trait.rs` 单测、`launch.rs` 单测）、`src/bin/*`（`latency_analyzer.rs`、`market_data_recorder.rs`、`random_strategy.rs`）、`benches/latency.rs`、`tests/subscription.rs` 及 `architecture/` 文档。

### 批次 1 验收标准
- [ ] `cargo fmt --all --check` 零差异
- [ ] `cargo clippy --workspace --all-targets` 零警告
- [ ] `cargo test --workspace` 全部通过（含新增 Seqlock Ring 单元测试：多类型读写、跨 Ring 隔离过滤、Overrun 恢复、排他锁 `flock` 拒绝双 Writer、布局指纹不匹配自动重置、多线程压力测试）
- [ ] `cargo test --workspace --test module_dependencies --test import_groups --test format_strings` 全通过
- [ ] `cargo shear` 零未使用/错放依赖（`bcast`、`rkyv`、`memmap2` 已彻底清理）
- [ ] `cargo build --bins --examples` 与 `cargo test --benches` 全通过
- [ ] 热路径发布（`MarketDataWriter::publish`）零堆分配、零 `&[u8]` 共享内存引用

---

## 批次 2：单调时钟体系、网络时间戳修正与 `layline` 基础设施清理

### 目标与设计契约
1. **单调时钟与 `LatencyMetric`**：
   - `layline::time` 新增 `MonotonicClock` / `get_monotonic_timestamp_nanoseconds()`（`CLOCK_MONOTONIC`）；保留 `get_current_timestamp_nanoseconds()` 用于墙钟/交易所时间/外部协议。
   - `LatencyMetric` 去掉所有 `assert!(t2 >= t1)`；明确区分 `kernel_receive_realtime_nanoseconds`（用于与交易所时间算 `network`）与单调内部阶段时间戳（或 `provider_wait_nanoseconds` + 单调阶段时间戳）。
   - `binance/mod.rs` 处理 SBE 多笔成交时同帧共享一次 `parsed_time`，不在 `for trade` 循环内重复读时钟。
2. **Socket 时间戳与基准工具**：
   - `layline::websocket::transport` 改用 `libc::CMSG_FIRSTHDR` / `CMSG_NXTHDR` / `CMSG_DATA`，检查 `MSG_CTRUNC`；去掉 `Arc<TransportTimes>` 双原子包装；同步修正 `architecture/market_data_provider.md` 中关于 TCP 粘包最后分片时间戳语义与缺失兜底的文档描述。
   - `src/bin/latency_baseline.rs` 复用 `layline::websocket` 的 timestamped TCP 传输层，删掉 160 行重复 `unsafe` 代码，补齐 `tcp_stream.set_nodelay(true)`。
   - `src/bin/latency_analyzer.rs` 遇到负 `network` 样本时记录 `negative_network_sample_count` 而不丢弃整窗正样本分位数。
3. **`process_metrics` 替换 Netlink**：
   - `crates/layline/src/process_metrics/process_reader.rs` 在遍历 `/proc/self/fd` 时，直接对 `FDTarget::Socket` 对应的 `fd` 调用 `libc::getsockopt(fd, libc::IPPROTO_TCP, libc::TCP_INFO, ...)` 提取 `tcpi_bytes_received` / `tcpi_bytes_acked`（非 TCP socket 返回 `EOPNOTSUPP` / `ENOPROTOOPT` 直接跳过）。
   - 删除 `tcp_sockets.rs` 的 netlink 扫描实现，从 `Cargo.toml` 移除 `netlink-packet-core`、`netlink-packet-sock-diag`、`netlink-sys`。
4. **`layline` 细节修复**：
   - 将 `layline::testing` 与 `layline::websocket::testing` 门控在 `#[cfg(any(test, feature = "testing"))]` 下，仅在各 crate 的 `[dev-dependencies]` 中开启 `layline = { workspace = true, features = ["testing"] }`（生产 Release 二进制不含任何 mock 代码）。
   - 修复 `crates/layline/build.rs`：解析 `.git/HEAD` 中的 `ref: <path>`，直接监听 `common_directory.join(ref_path)`，解决带斜杠分支提交不重跑的问题。
   - 修复 `gnosis/client.rs` 与 `celestia/client.rs` 中 `SecretBox::new(Box::new(*key.expose_secret()))` 改为 `SecretBox::init_with_mut`；`noise.rs` 按实际所需容量分配而非固定 65535B；`celestia/client.rs` 给 `connect_async` 加 `HANDSHAKE_TIMEOUT`。
   - 修复 `rate_limit/mod.rs`：`assert!(weight <= capacity)`（并补测 `capacity = 1, weight = 1`）。
   - `affinity.rs`：兼容无 `/sys/devices/system/node` 的单路内核；`src/bin/market_data_provider.rs` 尽早应用亲和性。

### 批次 2 验收标准
- [ ] 全局验收门禁全部通过（fmt / clippy / test / 源码检查 / shear / build）
- [ ] `netlink-*` 三个依赖已从 workspace 移除；`process_metrics` 单测验证 loopback TCP 收发字节准确且耗时 < 100 µs
- [ ] `cargo check --release --bins` 在不开启 `testing` feature 时完全通过，且生产构建无法引用 `layline::testing`
- [ ] `LatencyMetric` 单元测试覆盖时钟回拨场景且绝不 panic

---

## 批次 3：盘口状态机重写、3 个非 Fail-Fast 真 Bug 修复与连接池限流

### 目标与设计契约
1. **Spot `OrderBookState` 重写**（`crates/market_data_provider/src/order_book_state.rs`、`spot_depth.rs`、`binance/mod.rs`）：
   - `bids` / `asks` 改为预分配连续内存的有序 `Vec<PriceLevel>`（按 `FixedDecimal` 排序，二分查找 + 原地更新/删除），SBE 已同步态直接消费迭代器零 `Vec` 分配。
   - 初始快照 `SNAPSHOT_LIMIT = 5000`（`SPOT_DEPTH` 权重同步更新为 `250`）。
   - `apply_snapshot` 强制要求 `self.buffered` 非空且与快照满足重叠条件（`first_event.first_sequence <= snapshot.sequence + 1` 且至少有一条 `last_sequence > snapshot.sequence` 或最新 `last_sequence == snapshot.sequence`），绝不允许空缓冲假同步。
   - `SpotBook` 引入 `sync_generation: u64`，`reset_spot_book` / `resync_spot_books` 立刻 `abort()` 旧 `snapshot_task` 并递增 `sync_generation`，丢弃迟到旧快照。
   - 新增 Crossed-Book 校验（`best_bid >= best_ask` 时 `warn!` 并触发重同步）与每品种 10 分钟错峰单飞后台快照对账（同时最多 1 个后台对账请求在飞）。
2. **修复 3 个非 Fail-Fast 真 Bug**：
   - `instrument_rules.rs`：将 `"TRADING_HALT"` 修正为 Binance 真实的 `"HALT"` / `"BREAK"`（其余非交易状态仍按 Fail-Fast `panic`）。
   - `kline.rs`：废除 ±2.5 分钟 `align_to_interval`，改为精确检查 `T + 1ms` 与 5 分钟网格；遇到交易所维护恢复产生的合法短周期残缺 bar 记 `warn!` 跳过；空历史数组 `[]` 返回 `Ok(Vec::new())`。
   - `server/http.rs`：`validate()` 入口校验拒绝 `Spot + MarkPrice` 返回 `400 Bad Request`；`venue_stream::route` 保留 `unreachable!()` 作为内部防线。
3. **订阅路由一致性和连接池**：
   - 修复 `Coordinator` + `ExchangeRouter` 僵尸订阅：仅将实际在 Worker 上安装成功的 Topic 记入 `held`（或按 Worker 实例代数判断需重发），彻底消除假 `200 OK`；`ExchangeWorker` 退出循环前立即关闭 `commands` 接收端再执行 `disconnect().await`。
   - `WebSocketConnection` 修复 `Keepalive::Text` 在 `poll_ready` 被取消时丢 pong 的问题（挂起待发控制帧缓冲）。
   - `EndpointSet` 支持单 Endpoint 超出流上限（Futures 200 / Spot 1024）自动分片多条连接，并增加出站 WS 帧限速（Spot 5 帧/秒）。

### 批次 3 验收标准
- [ ] 全局验收门禁全部通过
- [ ] 新增单测覆盖：空缓冲快照被拒绝、断连前迟到旧快照被丢弃、Crossed-Book 触发重同步、错峰单飞对账、`"HALT"`/`"BREAK"` 放行、残缺 K 线与空 K 线不崩溃、`Spot+MarkPrice` 返回 HTTP 400、Worker 重启后部分失败不会导致下次 `/resubscribe` 返回假 `200 OK`、超过 200 streams 自动分片到第 2 条连接

---

## 批次 4：热核 I/O 引擎去阻塞与真忙轮询改造

### 目标与设计契约
1. **控制面彻底剥离热核数据通路**：
   - Gnosis 取 Key、SHM 文件创建与 `posix_fallocate` / `mmap` 移出热核（或由非热核准备就绪后交接）；
   - 每个 WebSocket 连接的建连（TCP + TLS + WS 握手）与 `SUBSCRIBE` 应答等待独立异步状态机驱动，严禁单条连接（如 `SpotJson` 5m K 线）重连或等待应答时阻塞 `SpotSbe` / `FuturesPublic` 的实时行情读取。
2. **热核轮询与批量排空**：
   - 删除 `keep_worker_awake()` 与每条消息一次的 `strategies.retain` + 单消息 `select!` 往返；
   - 为行情 TCP Socket 开启 Linux `SO_BUSY_POLL`（可配置微秒数，权限不足时降级打 `warn!` 一次）；
   - 实现有界公平批量排空（单连接连续最多处理 `MAX_FRAMES_PER_POLL = 16..32` 帧后轮转，防止单连接饿死其他连接与心跳）；SBE 多笔成交在同一批内直接连续写入全局 SPMC Ring，不再每笔退回外层事件循环。

### 批次 4 验收标准
- [ ] 全局验收门禁全部通过
- [ ] 集成测试验证：一条 Endpoint 卡在慢握手/断线重连期间，另一条活跃 Endpoint 的 BBO 帧延迟不受阻塞
- [ ] 单连接高频压测下，低频连接的心跳与行情不会被饿死
- [ ] 在开发机/基准机上重跑 `cargo bench -p market_data_provider` 与实盘延迟对比，记录阶段 4 延迟数据至 `architecture/latency_progress.md`
