# 批次 1 深度复盘学习资料：定点数与无 UB 全局 SPMC 共享内存总线

> 本资料记录了批次 1（`antigravity_refactor_phase_1`）重构的每一个核心问题：旧代码错在哪里、在实盘与 HFT 面试中会造成什么后果、新实现的底层原理（Rust 内存模型 / x86_64 硬件缓存 / Linux VM 子系统）以及面试答题要点。

---

## 一、 跨进程共享内存的 Rust Undefined Behavior (UB) 与 OS 级隐患

### 1.1 你之前犯了什么错？
在旧版 `crates/layline/src/shared_memory/`（`writer.rs`、`reader.rs`）中：
1. 使用 `memmap2::MmapOptions::new().map(&file)` 映射 `/dev/shm/*.dat`，并直接调用 `memory_map.as_ref()` 和 `&memory_map[METADATA_RANGE]`，把整块 8 MiB 共享内存暴露成了 Rust 的不可变引用 **`&[u8]`**。
2. 创建文件时仅调用了 `file.set_len(RING_FILE_LENGTH)`（底层为 `ftruncate`）。
3. 写端打开文件时没有加任何操作系统级排他锁（`flock`），仅靠文档约定“只有交易所 worker 会创建 `MarketDataWriter`”。
4. 依赖人工记忆维护 `const FORMAT_VERSION: u32 = 1`，当结构变化或升级重置时直接把原文件 `producer_position` 归零，而运行中的读端只在 `open()` 时检查一次头信息。

### 1.2 为什么这是致命的？会有什么后果？
- **后果 1：真正的 Rust / LLVM Undefined Behavior（哪怕“一进程只写、多进程只读”！）**
  - **常见误区**：很多人以为进程 A 和进程 B 拥有独立的虚拟地址空间，且进程 B 自己从不写，所以进程 B 持有 `&[u8]` 就安全。**完全错误！**
  - 当两个进程对同一个 `/dev/shm` 文件执行 `MAP_SHARED` 映射后，它们的虚拟地址通过页表指向**完全相同的物理内存页和 CPU Cache Line**。对 CPU 硬件和 LLVM 内存模型而言，这等同于同一个进程里的线程 A 写、线程 B 读。
  - 在 Rust 中，`&[u8]`（不含 `UnsafeCell`）向编译器做出了严格的数学承诺（LLVM `readonly` / `noalias`）：**在此引用的整个生命周期内，底层内存的任何字节都不会被任何主体（其他线程、其他 `MAP_SHARED` 进程、DMA）修改**。
  - 一旦违背此假设，编译器可以合法地：① 把循环里的内存读外提到寄存器（导致自旋轮询变成死循环）；② 对同一个字段二次重读（Rematerialization）——例如第一次读到合法的枚举判别值 `1..=7` 放进分支跳转表，第二次直接从内存重读作为跳转表下标，恰逢写端覆写了该字节，直接跳飞引发 `SIGSEGV`。
  - 更隐蔽的是 **Overrun 套圈时的 Data Race UB**：当读端较慢正在对槽位做非原子 `memcpy`（`copy_from_slice`），写端绕了一圈追尾并发对该槽位做非原子写入。在 Rust / C++20 内存模型里，**非原子读与并发非原子写相遇即 Data Race = 立即 UB**，即便你事后检查序列号丢弃数据也无法挽回；更何况如果直接把撕裂字节读进包含 `NonZeroU64` 或 `enum` 的结构体，**仅仅物化出 `NonZeroU64(0)` 或非法枚举值本身就是立即 UB**！
- **后果 2：`ftruncate` 导致热路径 `SIGBUS` 硬杀进程 + 冷启动缺页尾延迟**
  - Linux `tmpfs`（`/dev/shm`）上，`ftruncate` 只修改文件长度元数据，**并不分配真实物理页**。
  - 每次第一次写入新的 4 KiB 页面时触发 Minor Page Fault（微秒级抖动）；一旦 `/dev/shm` 剩余空间耗尽，热路径写端触页直接收到内核信号 **`SIGBUS`**——进程当场暴毙，Rust 的 panic hook、日志刷盘、Bark 告警**全部不会执行**。
- **后果 3：双写者静默破坏共享内存**
  - 运维误起第二个实例、或 Worker 退出重拉竞态下两个写端同时打开同一个文件，都会静默写乱游标和帧头。

### 1.3 正确的 HFT 修复方案（批次 1 实现）
位置：`crates/layline/src/shared_memory/{ring_format.rs, writer.rs, reader.rs}`
1. **彻底消灭 `&[u8]`**：自研极简 `RawMmap`，直接调用 `libc::mmap`，内部只保留 `NonNull<u8>` 裸指针与所有权 `File`（确保文件句柄与排他锁在对象整个生命周期内存活，`Drop` 时 `munmap`）。
2. **`posix_fallocate` + `MAP_POPULATE`**：打开写端时用 `libc::posix_fallocate` 在初始化阶段就把整块 8 MiB 物理页提交到位（空间不足直接在冷启动阶段报错返回 `Err`，永不在热路径 `SIGBUS`），并配合 `MAP_SHARED | MAP_POPULATE` 预建立页表，消除冷启动预热期缺页抖动。
3. **写端 `flock(LOCK_EX | LOCK_NB)`**：由 Linux VFS 强制保证单写者排他，第二个写者打开直接失败（OS over convention）。
4. **Seqlock 协议（Cache-Line 对齐定长槽）**：
   - **Header 布局（128 B = 2 条 Cache Line）**：
     - Cache Line 0（偏移 `0..64`，除重置时递增的 `epoch` 外只读）：`magic ("MDPRING1")`、编译期自动计算 ABI 指纹 `layout_fingerprint: u64`（FNV-1a 混合 `market_data_type`、`slot_stride`、`slot_count`、`payload_words`、`size_of::<T>()`、`align_of::<T>()`、`Currency::COUNT`、`Exchange::COUNT`、`UnderlyingType::COUNT`、`ORDER_BOOK_DEPTH`、`FIXED_DECIMAL_SCALE`）、`epoch: AtomicU64`（重置时递增）、`slot_stride`、`slot_count`、`market_data_type`。
     - Cache Line 1（偏移 `64..128`）：`published_sequence: AtomicU64`，与 reader 每轮读取的 `epoch` 分处两条 cache line，避免 writer 每条消息更新它时和 reader 的 poll 互相失效。
   - **定长槽布局**：按类型特化 Cache-Line 对齐步长（`Bbo`/`Trade`/`Price` 为 128 B = 2 条 Cache Line，`Kline` 为 256 B，`OrderBook` 为 512 B）。每槽前 8 字节为 `version: AtomicU64`，后面为按 8 字节对齐的载荷字块。
   - **写端三步协议（零堆分配）**：
     1. 将目标槽 `version` 置为奇数 `seq * 2 - 1`（`Ordering::Release`）+ `fence(Ordering::Release)`；
     2. 将载荷编码为纯 `u64` 寄存器数组，逐字调用 `AtomicU64::store(word, Ordering::Relaxed)` 写入槽位；
     3. 将 `version` 置为偶数 `seq * 2`（`Ordering::Release`），更新 Header `published_sequence`（`Ordering::Release`）。
   - **读端四步协议（零 Data Race UB、零非法值物化）**：
     1. 检查 Header `epoch`（`Acquire`），若变更则重置；
     2. 读目标槽 `v1 = version.load(Ordering::Acquire)`：
        - `v1 < seq * 2`（含正在写的奇数 `seq * 2 - 1`）→ 尚无新消息，直接返回；
        - `v1 > seq * 2` → 写端已套圈 Overrun，记 `warn!` 并重置到最新 `published_sequence + 1`；
     3. 用 `AtomicU64::load(Ordering::Relaxed)` 把载荷读入栈上 `[u64; MAX_PAYLOAD_WORDS]`（纯 `u64` 任何位模式都合法，绝不提前物化 `enum` 或 `NonZeroU64`！）；
     4. `fence(Ordering::Acquire)` 后再读 `v2 = version.load(Ordering::Relaxed)`：若 `v2 != v1` 说明读到一半被写端套圈撕裂，直接丢弃栈数组并重置；只有 `v2 == v1 == seq * 2` 确认快照 100% 一致后，才把 `words` 解码为合法 Rust 类型！
   - **性能说明**：在 x86_64（TSO 强内存模型）上，`AtomicU64::load/store(Ordering::Relaxed)` 编译出来的就是普通 `mov` 指令，与 `memcpy` 速度完全一致，但满足严格的 Rust/LLVM 内存模型无 UB 要求！

---

## 二、 伪广播架构（每策略独立 Ring）+ 热路径堆分配 + `rkyv` 四次拷贝

### 2.1 你之前犯了什么错？
1. 引入了 SPMC 广播库 `bcast`，却给每个策略在 `{root}/{strategy_name}/...` 下单独建一套 8 MiB 文件。
2. `SerializedMarketData::new` 每处理一条 BBO/Trade 都调用 `rkyv::to_bytes` 在堆上分配新的 `AlignedVec`，写完立刻 `free`。
3. `ExchangeWorker::publish` 遍历 `HashMap<StrategyName, StrategyRings>`（受随机哈希种子影响的随机遍历顺序！），再查 `topics.contains` 和 `writers[&ring_key]`，逐个策略重复 `memcpy` 和 `Release` 栅栏。
4. 读端每次 `poll` 先把栈上 1024 字节 `PayloadBuffer` 清零，拷入后再调 `rkyv::from_bytes` 跑完整 `bytecheck` 反序列化，塞进 736 字节 `MarketData` 枚举按值传给闭包；且 `readers` 按 `HashMap` 随机顺序无上限排空单条 Ring（高频 `TRADE` 可饿死 `BBO`），并在每次回调之后才给下一条消息打 `received_at_nanoseconds`，把策略处理耗时错误计入共享内存 `transport` 延迟。

### 2.2 正确的 HFT 修复方案（批次 1 实现）
1. **全局 SPMC 广播（写 1 次，读 $N$ 次）**：
   - 路径收敛为 `{root}/{exchange}/{SPOT|PERP}/{market_data_type}.dat`。
   - `ExchangeWorker` 删除 `StrategyRings`，改为定长 13 槽数组（现货没有 `MarkPrice`，所以是 `UnderlyingType::COUNT * MarketDataType::COUNT - 1`）；`publish` 直接按有效的 `(underlying_type, market_data_type)` 数组下标 $O(1)$ 写一次，零 `HashMap` 查找、零堆分配、零策略间优先级反转！
   - 删掉 `bcast`、`rkyv`、`memmap2` 三个依赖。
2. **读端零拷贝过滤 + 确定性优先级 + 有界公平轮询**：
   - `MarketDataReader` 只读映射（`PROT_READ`），内部按确定性优先级 `BBO > OrderBook > Trade > AggregateTrade > MarkPrice > IndexPrice > Kline` 排序。
   - 单轮 `poll` 对每个 Ring 设定上限 `MAX_MESSAGES_PER_RING_POLL = 64`，防止 Trade 洪峰饿死 BBO。
   - 读出槽位瞬间立刻打 `received_at_nanoseconds`，不把上一条回调耗时算入 `transport`。
   - 先用 `words[0]` 打包的 64 位 `Instrument` 在 `InstrumentFilter` 里 $O(1)$ 过滤（单品种 Ring 只需一次寄存器 `u64 == u64` 比较），无关品种直接跳过整个结构体解码；命中后以 `&MarketData` 按引用回调，消灭大枚举按值栈拷贝。

---

## 三、 热路径 128 位 `rust_decimal::Decimal` 的性能陷阱

### 3.1 你之前犯了什么错？
在所有热路径行情消息（`Bbo`、`Trade`、`OrderBook`、`Price`、`Kline`）、SBE 解码、JSON 扫描器和本地 `OrderBookState` 中全部使用 16 字节 `rust_decimal::Decimal`。
- 每个 `PriceLevel` 占 32 字节（一条 64B Cache Line 只能装 2 档）。
- `Decimal` 带动态十进制缩放位，每次 `<` / `==` 比较都需要软件 96 位乘除重缩放（`BTreeMap<Decimal, Decimal>` 每次插入查找要做 $O(\log N)$ 次 96 位软件对齐！）。
- Binance SBE 在网络线上本来发的就是硬件友好的 `i64 mantissa + i8 exponent`，转成 `Decimal` 白白挥霍了二进制协议的优势。

### 3.2 正确的 HFT 修复方案（批次 1 实现）
位置：`crates/layline/src/types/fixed_decimal.rs`、`crates/market_data_provider/src/aggregation.rs`
- 引入 `#[repr(transparent)] pub struct FixedDecimal(i64)`，固定十进制缩放 `SCALE = 10^8`（8 位小数，与 BTC 聪精度和 Binance Spot SBE 原生 `-8` 指数一致）。
- **为什么既快又 100% 精确**：十进制固定缩放整数不是二进制浮点数（`f64`），8 位小数内的每个十进制值都绝对精确、零舍入误差，范围 `[-922 亿, +922 亿]`；同时 `<`、`==`、`+`、`-` 全编译为单周期 64 位 CPU 指令，`PriceLevel` 体积直接减半到 16 字节（一条 Cache Line 装 4 档）。
- **无损 Fail-Fast 防线**：`from_str_exact`（零堆分配 ASCII 扫描）、`from_mantissa_exponent`、`TryFrom<Decimal>` 全部采用 `checked` 算术，只要遇到非零第 9 位小数或溢出 `i64` 立即返回 `Err`，绝不静默截断。
- **乘加防溢出**：`VolumeWeightedAveragePrice` 使用 `i128` 累加 `price.raw() * size.raw()`（范围达 $1.7 \times 10^{38}$），杜绝乘法溢出。

---

## 四、 HFT 面试高频追问与标准答法速查

1. **面试官问：“多进程共享内存里单写多读，Rust 里怎么保证没有 UB？”**
   - 答题要点：① 不能用 `memmap2` 暴露 `&[u8]`（跨进程 `MAP_SHARED` 修改同一物理页会违背 LLVM `readonly`/`noalias`）；② Seqlock 套圈时非原子拷贝构成 Data Race UB 且可能物化非法 `enum`/`NonZero`；③ 用 `libc::mmap` 裸指针 + `AtomicU64(Relaxed)` 按字块搬运到栈上 `[u64; N]`，做完 `fence(Acquire)` + 二次 `version` 校验确认一致后再解码，x86_64 上零额外开销且严格符合 Rust 内存模型；④ 写端配合 `posix_fallocate` + `MAP_POPULATE` 防 `SIGBUS` 和缺页抖动，`flock(LOCK_EX | LOCK_NB)` 保证排他写。
2. **面试官问：“行情总线为什么选全局 SPMC 而不是每个策略独立写一份？”**
   - 答题要点：写端热核是系统唯一公共瓶颈，每策略复制会导致 $O(N)$ 拷贝、DTLB/L1d 污染和按遍历顺序决定的策略间尾延迟不公平；全局 SPMC 让写端 $O(1)$ 零分配直写一次，消费者只读映射并在读端做 L1 寄存器级 `Instrument` 过滤（1~2 ns），同时防止故障策略写坏总线。
3. **面试官问：“价格为什么不用 `f64` 也不用 `rust_decimal`？”**
   - 答题要点：`f64` 二进制浮点无法精确表示十进制 tick（`0.1 + 0.2 != 0.3`）；`rust_decimal` 是 128 位动态 scale 软件十进制，体积翻倍且每次比较都要做 96 位缩放对齐；`i64` 固定十进制缩放（$10^{-8}$）兼具十进制绝对精确性与单周期整数指令性能，乘加中间态提升到 `i128` 即可彻底消除溢出风险。
