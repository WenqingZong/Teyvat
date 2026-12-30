# 批次 2 深度复盘学习资料：时钟体系、Linux 网络时间戳、内核指标与工程基础设施

> **目的**：事无巨细地复盘批次 2 中暴露出的每一处错误、背后的 Linux/HFT 底层原理、真实生产后果、最简正确的修复方式，以及 HFT 系统工程面试中常见的高频追问。

---

## 一、时钟体系的致命混用：用 `CLOCK_REALTIME` 测内部延迟 + 自杀式 `assert!`

### 1. 你原本犯了什么错
- `layline::time` 只有 `SystemTime::now()`（底层是 Linux `CLOCK_REALTIME`），被同时用于**对外协议**（交易所 HMAC 签名、ClickHouse 时间戳、Gnosis 防重放）和**系统内部延迟测量**（`LatencyMetric` 全阶段、`MarketDataWriter::publish`、`MarketDataReader::poll`、`latency_analyzer`、`latency_baseline`）。
- 更致命的是，`LatencyMetric::record_*` 中写了 5 个 `assert!(t2 >= t1)`，`latency_analyzer` 里写了 8 个 `.checked_sub(...).expect(...)`，一旦时钟倒退就立即 `panic!` 杀死行情服务或监控进程。
- `BinanceConnector::handle_sbe_frame` 在 `SbeFrame::Trades` 的 `for` 循环内部对每笔成交都读一次时钟，一帧 N 笔成交做 N 次无效的时钟读取。

### 2. 真实后果是什么
- **`CLOCK_REALTIME` 不是单调时钟**：NTP / `chronyd` 校时、闰秒（leap second）或云服务器宿主机时间步进（VPS 上极其常见）会让 `CLOCK_REALTIME` 瞬间回拨几毫秒到几百毫秒。
- **单点级联雪崩**：一旦发生 NTP 回拨，`market_data_provider` 在 `record_parsed` / `record_write` 里直接 `panic!`，进程退出，正在跑的全部策略集体断粮；就算行情服务没挂，`latency_analyzer` 也会在 `checked_sub().expect()` 里立刻自杀。
- **为什么不能用 `std::time::Instant` 直接写进共享内存**：Rust 的 `Instant` 是不透明类型，不暴露原始数值，也**不保证跨进程共享同一零点**。而 Linux 的 `libc::clock_gettime(libc::CLOCK_MONOTONIC, ...)` 走 vDSO（约 15 ns，无系统调用陷入），并且**同一台机器上所有进程共享完全相同的开机单调基准**，可以直接通过 `/dev/shm` 在 `market_data_provider` 与策略进程之间精确作差。

### 3. 正确且最简的修复是什么
- **清晰划分两种时钟的边界（`crates/layline/src/time.rs`）**：
  - `get_current_timestamp_nanoseconds()`（`CLOCK_REALTIME`）：只用于外部世界（交易所签名、Gnosis/Celestia 协议、ClickHouse 窗口边界、与交易所 Unix 时间戳对比）。
  - `get_monotonic_timestamp_nanoseconds()`（Linux vDSO `CLOCK_MONOTONIC`）：用于一切内部延迟和耗时统计（`LatencyMetric` 6 个内部阶段、`writer` 写入时刻、`reader` 读出时刻、`latency_analyzer` 处理完成时刻、`latency_baseline`）。
  - `Clock` trait 同时提供 `now()`（墙钟）与 `monotonic_now()`（单调），避免误把交易所 HMAC 签名（`strategy` 的 `order_entry`/`user_data`）切成单调时钟导致下单全部被交易所拒签。
- **`SO_TIMESTAMPING` 墙钟到单调时钟的唯一锚点转换（`crates/layline/src/websocket/transport.rs`）**：
  - Linux `SO_TIMESTAMPING` 的软件时间戳 `ts[0]` 永远是 `CLOCK_REALTIME`。
  - 在 `recvmsg` 返回的瞬间，一次性采样 `(user_space_monotonic, user_space_wall)`：
    - 保留 `kernel_receive_wall_time_nanoseconds = kernel_wall`（供 `latency_analyzer` 计算 `network = kernel_wall - exchange_time`）；
    - 把内核等待耗时 `kernel_wait = user_space_wall.saturating_sub(kernel_wall)` 折算回单调坐标系：`kernel_monotonic = user_space_monotonic.saturating_sub(kernel_wait).max(1)`。
  - 从这一刻起，消息进入系统后的全部 6 个内部阶段及跨进程传输都在同一把 `CLOCK_MONOTONIC` 尺子上度量。
- **删除全部自杀式 `assert!` / `expect()`**：
  - `LatencyMetric::record_*` 变成纯粹的 1 行赋值；`latency_analyzer` 全部内部作差改为 `saturating_sub`；`close_window` 遇到墙钟未前进时 `warn!` 并 clamp 而不是 `panic!`。
- **SBE `Trades` 整帧共享一次 `parse_time`**：记录 `pending_start = self.pending.len()`，循环推入所有成交后只调一次 `self.clock.monotonic_now()`，统一回填。

### 4. HFT 面试高频追问
- **Q：`CLOCK_MONOTONIC` vs `CLOCK_MONOTONIC_RAW` vs `RDTSC` 有什么区别？**
  - `CLOCK_MONOTONIC` 永不倒退，但速率会受 NTP `adjtime` 微调（slew），因此长区间内 1 秒接近真实 SI 秒，适合跨秒/跨分钟统计与通用延迟监控；
  - `CLOCK_MONOTONIC_RAW` 完全不受 NTP 频率微调影响，适合极短区间纳秒级微基准；
  - 顶级 HFT 内核旁路热路径直接用 `RDTSC` / `RDTSCP`（~5–8 ns）配合开机校准的 TSC 频率系数（前提是 CPU 具备 `constant_tsc` + `nonstop_tsc` 标志，跨核同步）。
- **Q：为什么 `LatencyMetric` 加了一个 `u64` 字段（从 6 个变成 7 个）没有增加 ring 槽位大小？**
  - 批次 1 的槽位按 cache line 对齐（`Bbo`/`Trade`/`Price` 128 B、`Kline` 256 B、`OrderBook` 512 B），原本各有 16–120 B 的对齐余量。新增 8 B 后依然完全装在原步长内（由 `ring_format.rs` 编译期 `const _` 断言保证），且 `compute_layout_fingerprint` 自动刷新指纹。

---

## 二、Linux Socket `SO_TIMESTAMPING`、手算 `cmsghdr` 与 `Arc<TransportTimes>` 过度设计

### 1. 你原本犯了什么错
1. **手算 `cmsghdr` 字节偏移**：在 `transport.rs` 和 `latency_baseline.rs` 两处各写了一遍 `align_up(size_of::<libc::cmsghdr>())` 和手动指针加减解析 control message，并且完全忽略 `message.msg_flags & libc::MSG_CTRUNC` 截断标志。
2. **文档与实现语义矛盾**：`architecture/market_data_provider.md` 声称“缺失时间戳是内核 bug，直接 panic”，实际上代码已经悄悄做了 userspace fallback；同时没有写明 Linux TCP `SO_TIMESTAMPING` 只返回**最后一个 `skb`** 的字节流语义。
3. **无意义的 `Arc<TransportTimes>` + 双 `AtomicU64`**：`TimestampedTcpStream` 和 `TungsteniteClient` 跑在同一个单线程 worker 上，且每次 `stream.next().await` 之后才读取时间戳，原本却堆分配一个 `Arc<TransportTimes>`，每次 `recvmsg` 做 2 次 `Release` store，每次出帧做 2 次 `Acquire` load。
4. **160 行 `unsafe` 重复拷贝 + `latency_baseline` 忘开 `TCP_NODELAY`**：`src/bin/latency_baseline.rs` 把整套 `TimestampedTcpStream` + `recvmsg` + `cmsghdr` 完整复制粘贴了一遍，还忘了调 `tcp_stream.set_nodelay(true)`。
5. **`latency_analyzer` 窗口丢弃 Bug**：10 秒窗口内有 10,000 条 BBO，只要有 1 条因为交易所与本机时钟偏差出现负值，`NetworkLatencySamples::percentiles()` 就返回 `Err` 把整整 10 秒的正样本百分位全部扔掉。

### 2. 真实后果是什么
- **手算 `cmsghdr` 违背 POSIX ABI**：不同 libc（glibc vs musl）和不同架构下 `CMSG_ALIGN` / `cmsghdr` 填充规则有差异，手写对齐极易出现静默解析错位；不检查 `MSG_CTRUNC` 会在未来增加辅助消息时静默丢失时间戳。
- **忽略 `TCP_NODELAY` 会扭曲基准测试**：开启 Nagle 算法 + 对端 Delayed ACK 会在发送控制帧（订阅、Pong）时引入最高 40 ms 的额外延迟，使基准探针与生产行为不一致。
- **多余的 `Arc` 和原子操作**：虽然单线程下无缓存行争用，但平白多了一次堆间接跳转、两个原子字段和冗余的 `ActiveConnection` 包装结构，违背简洁原则。
- **丢弃整个窗口的网络延迟**：在两台时钟偏差接近 RTT（例如同城机房 RTT 1 ms，时钟偏移 0.8 ms）的场景下，少量样本出现负值是常态；全部扔掉会导致 Grafana 长期大面积空白，完全丧失网络抖动可观测性。

### 3. 正确且最简的修复是什么
- **改用标准 POSIX `CMSG_*` 宏 + `MSG_CTRUNC` 检查（`crates/layline/src/websocket/transport.rs`）**：
  - 使用 `libc::CMSG_FIRSTHDR`、`libc::CMSG_NXTHDR`、`libc::CMSG_DATA`、`libc::CMSG_LEN`，删除手写 `align_up`。
  - 检查 `(message.msg_flags & libc::MSG_CTRUNC) != 0` 并打 `warn!`。
- **彻底干掉 `Arc<TransportTimes>`、`AtomicU64` 和 `ActiveConnection`**：
  - `tokio_tungstenite::WebSocketStream::get_ref()` 返回 `&MaybeTlsStream<S>`，`MaybeTlsStream::get_ref()` 直接返回 `&S`（即 `&TimestampedTcpStream`）。
  - `TimestampedTcpStream` 只需一个普通字段 `last_read_option: Option<ReadTimestamps>`，`poll_read` 里直接赋值，`TungsteniteClient::next()` 一行 `stream.get_ref().get_ref().last_read()` 零成本读取！
- **复用 `TimestampedTcpStream` 并开启 `TCP_NODELAY`（`src/bin/latency_baseline.rs`）**：
  - 删除 `latency_baseline.rs` 中全部 300+ 行重复代码，直接复用 `layline::websocket::TimestampedTcpStream`，并在 `connect()` 里显式调用 `tcp_stream.set_nodelay(true)`。
- **保留正样本百分位 + 并行报告负样本计数（`src/bin/latency_analyzer.rs` & `crates/layline/src/celestia/latency.rs`）**：
  - 删除 `NetworkLatencyError`；正样本照常入直方图并上报 `network: Some(...)`，负样本独立累加到 `negative_network_sample_count`，日志格式输出 `5.00/10.00/15.00/20.00/25.00 (2 negative)`，既不丢失有效统计，也清晰暴露时钟偏差。

### 4. HFT 面试高频追问
- **Q：Linux TCP 上 `SO_TIMESTAMPING` 有什么根本局限？**
  - TCP 是**面向字节流**的协议，内核可以把多个先后到达的 TCP segment（多个 `skb`）合并进一次 `recvmsg` 拷贝中，但 `recvmsg` 只返回一个 `SCM_TIMESTAMPING` 控制消息，其时间戳是本次拷贝所触及的**最后一个 `skb`** 的接收时间。
  - 因此，如果前一条 WebSocket 帧和后一条帧合并在同一次 `recvmsg` 中被读出，前一条帧记录的 `kernel_receive_time` 会**偏晚**（等于后一个包的到达时间），从而低估前一条帧的内核排队时间。如果要做逐包硬件精确打点，需要使用 UDP 组播行情（每包独立 `recvmsg`）或基于 `AF_XDP` / Solarflare `ef_vi` / DPDK 的用户态协议栈。
- **Q：硬件时间戳（`SOF_TIMESTAMPING_RX_HARDWARE`）和软件时间戳（`SOF_TIMESTAMPING_RX_SOFTWARE`）的区别？**
  - 软件时间戳在驱动收包进入 `netif_receive_skb`（NAPI softirq）时由内核读取系统时钟打点，无法观测网卡 DMA 与中断合并（interrupt coalescing / `ethtool -C`）造成的延迟；
  - 硬件时间戳由支持 PTP 的网卡 PHY/MAC 在帧到达网口的瞬间直接打在硬件时钟上，精度达几十纳秒，需要物理网卡支持并配合 `ptp4l`/`phc2sys` 同步。

---

## 三、`process_metrics` 用 Netlink `sock_diag` 全表扫描内核 TCP 哈希表

### 1. 你原本犯了什么错
- 为了统计**本进程自己打开的几个 TCP socket** 的收发字节数，代码引入了 `netlink-packet-core`、`netlink-packet-sock-diag`、`netlink-sys` 三个依赖，每次采样都要新建一个 `NETLINK_SOCK_DIAG` socket、分配 64 KiB 缓冲区、向内核发 `NLM_F_DUMP` 请求遍历整张全局 TCP 哈希表（IPv4 + IPv6 两轮），再按 inode 过滤出属于本进程的几个 socket。
- 你自己甚至在 `architecture/overview.md` 里记录了这个痛点：“31 GB 的开发机上约 1 ms，其余读取共约 0.1 ms”——90% 的采样开销全浪费在扫描别人的 socket 上。

### 2. 真实后果是什么
- **复杂度错误**：算法复杂度是 $O(\text{内核全局 TCP 哈希表桶数} + \text{全机 socket 数})$，而不是 $O(\text{本进程 socket 数})$。内存越大（如 256 GB 交易服务器，内核 `tcp_hashinfo` 有几十万个桶），每次 dump 耗时越长，还会持锁遍历内核网络栈桶，干扰热核网卡收包！
- **依赖膨胀与安全面扩大**：为了一件 20 行 libc 就能办完的事，引入了 3 个第三方 netlink 编解码 crate，增加编译时间、二进制体积和供应链审计面。

### 3. 正确且最简的修复是什么
- 你在 `process_reader.rs` 里**本来就已经在遍历 `/proc/self/fd`** 拿到本进程每一个 socket 的 `fd.fd` 了！
- 直接对该 `fd` 调用一次 `libc::getsockopt(fd, libc::IPPROTO_TCP, libc::TCP_INFO, &mut info, &mut len)`：
  - 是 TCP socket → 内核直接从 `fd -> struct file -> struct socket -> struct tcp_sock` $O(1)$ 拷贝 `tcpi_bytes_received` 和 `tcpi_bytes_acked`；
  - 是 UDP / Unix / netlink / 已并发关闭的 fd → 返回 `-1`（`EOPNOTSUPP` / `ENOPROTOOPT` / `EBADF`），直接返回 `None` 跳过；
  - 额外校验内核写回的 `length` 覆盖了两个字段的偏移，兼容任意内核版本。
- 结果：**删除 100+ 行 netlink 代码、删除 3 个外部 crate、零堆分配、采样耗时从 1–3 ms 降到几十微秒（10x–30x 提速）**。

### 4. HFT 面试高频追问
- **Q：为什么监控一个进程自己的 socket 状态绝对不应该用 `NETLINK_SOCK_DIAG` dump？**
  - 除了 $O(\text{全局桶数})$ 的耗时，内核在遍历 `inet_hashinfo` 时需要持有每个桶的 spinlock，且在多核高并发收发包时会与 softirq 争抢缓存行（cache line bouncing），给正在跑热路径的交易核心引入微秒级抖动。对自身已知 FD 调 `getsockopt(TCP_INFO)` 只锁单个 `sock`，几乎零副作用。

---

## 四、`layline` 基础设施的 6 处隐蔽工程缺陷

### 1. `layline::testing` 与 `layline::websocket::testing` 无条件编进生产二进制
- **错在哪**：因为其他 crate 的测试要用 `test_bbo`、`MockClock`、`mock_websocket`，原本直接把它们设为无条件 `pub mod`，文档写着“生产代码不调用它只靠约定”。这公然违背了你自己 `AGENTS.md` 的原则：**“Compiler over convention”**。
- **后果**：测试 fixture、`MockVenue` 和相关代码全部编进生产 release 二进制，增大代码体积，且任何失误 import 都会静默编译通过。
- **修复**：在 `crates/layline/Cargo.toml` 定义 `[features] testing = []`，用 `#[cfg(any(test, feature = "testing"))]` 门控两个模块，只在需要它们的 crate 的 `[dev-dependencies]` 开启 `layline = { workspace = true, features = ["testing"] }`。`cargo check --release --bins` 直接在编译期证明生产二进制完全隔离测试代码。

### 2. `crates/layline/build.rs` 在带 `/` 的分支名上产生过期 `GIT_COMMIT_HASH`
- **错在哪**：`build.rs` 只监听 `.git/refs/heads` 目录本身。在 Linux 文件系统中，目录的 `mtime` 只在其**直接子项**增删时改变；当你位于 `feat/refactor` 或 `user/fix` 分支时，commit 更新的是 `.git/refs/heads/feat/refactor`，`.git/refs/heads` 的 `mtime` **根本不变**！
- **后果**：`GIT_COMMIT_HASH` 静默停留在旧 commit，写入 ClickHouse 的延迟报告与日志标注了错误的构建版本，事后排查线上回归时误导判断。
- **修复**：直接读取 `.git/HEAD`，若以 `"ref: "` 开头，把 `common_directory.join(ref_path)` 加入 `cargo::rerun-if-changed`（若 ref 尚在 `packed-refs` 中尚未生成松散文件，则监听其最近已存在的祖先目录），彻底解决所有嵌套分支名与 packed ref 场景。

### 3. `SecretBox` 拷贝时的栈明文残留
- **错在哪**：`gnosis/client.rs` 和 `celestia/client.rs` 都写了 `SecretBox::new(Box::new(*key.expose_secret()))`。
- **后果**：`*key.expose_secret()` 先把 32 字节 X25519 私钥**按值解引用拷贝到当前函数栈帧上**，再 `Box::new(...)` 搬到堆里。函数返回后栈上的 32 字节私钥副本**不会被 zeroize 清零**，一直残留在栈内存中，直到被后续调用覆盖（若发生 core dump 或内存转储就会泄露私钥）。
- **修复**：在 `layline::noise` 提供 `pub fn clone_key`，复用 `SecretBox::init_with_mut(|dst| dst.copy_from_slice(key.expose_secret()))`，直接在堆内存原地拷贝，不经过任何未清零的栈临时对象。

### 4. `noise.rs` 每次加解密固定分配 65,535 字节 + `celestia/client.rs` 建连无超时
- **错在哪**：
  - `noise::encrypt` / `decrypt` 无论明文多短（比如 8 字节的 `Ack`），每次都 `vec![0u8; 65535]` 分配并清零 64 KiB 内存再 `truncate`；
  - `celestia/client.rs::connect` 只给 Noise 握手加了 `HANDSHAKE_TIMEOUT`，却忘了给 `connect_async(...)`（TCP + TLS + WebSocket 升级）加超时。
- **后果**：
  - 每次发心跳/Ack 都触发 64 KiB 大块分配与 `memset(0)`，增加分配器压力和缓存污染；
  - 如果 Cloudflare 边缘节点或网络出现半开黑洞（SYN 丢包或 TLS 卡死），`connect_async` 会卡死数分钟（取决于操作系统默认 TCP 超时）甚至更久，导致 Celestia 上报器长期停摆、outbox 溢出丢样本。
- **修复**：
  - `encrypt` 只分配 `plaintext.len().saturating_add(MAX_NOISE_OVERHEAD).min(MAX_NOISE_MESSAGE_LENGTH)`（`Noise_IK` 最大开销 96 字节），`decrypt` 只分配 `ciphertext.len().min(MAX_NOISE_MESSAGE_LENGTH)`；
  - `connect_async` 外层直接包一层 `timeout(HANDSHAKE_TIMEOUT, ...)`。

### 5. `rate_limit` 的 Off-by-One 边界 Bug：`weight < capacity`
- **错在哪**：`assert_weight_below_capacity` 写了 `assert!(weight < capacity)`，而 `discounted_capacity(1)` 的结果就是 `1`。
- **后果**：任何一个限流额度为 1（例如每秒 1 次的接口，或单次请求权重恰好等于窗口容量）的限流器，在第一次 `try_acquire(1)` 时直接 `panic!`——一个完全合法的配置把自己炸死。
- **修复**：改为 `assert!(weight <= capacity, ...)`（`assert_weight_within_capacity`），并在 `FixedWindow` 和 `SlidingWindow` 中补充 `capacity = 1, weight = 1` 的回归测试。

### 6. `affinity.rs` 在无 NUMA 的单路 Linux 内核上启动失败
- **错在哪**：`read_host_topology` 硬依赖 `/sys/devices/system/node` 目录存在。
- **后果**：很多云 VPS、轻量容器或裁剪过的单路 Linux 内核编译了 `CONFIG_NUMA=n`，内核压根不导出 `/sys/devices/system/node`，导致 `Topology::host()` 直接报错拒绝启动。
- **修复**：读取 `/sys/devices/system/node` 遇到 `ErrorKind::NotFound` 时，优雅回退为单一 `node 0 => online`（所有在线 CPU 同属 NUMA node 0），其余校验逻辑与 SMT sibling 检查保持完全不变。

---

## 五、本批次架构原则小结（简洁性自检）

回顾本批次的所有改动，最值得记住的一条工程铁律是：**好的修复往往是做减法，而不是做加法**。
- 删除了 `Arc<TransportTimes>`、`AtomicU64`、`ActiveConnection`；
- 删除了 `latency_baseline.rs` 中 300+ 行重复 `unsafe` 代码；
- 删除了 3 个 netlink crate 和 100+ 行 `sock_diag` 解析代码；
- 删除了 `NetworkLatencyError` 和 5 个自杀式 `LatencyMetric` 断言。

代码更短了，抽象层级更少了，依赖更少了，同时正确性、可移植性和延迟性能全部大幅提升。
