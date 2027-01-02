# 系统总览

Teyvat 是一个量化交易系统的唯一代码库，命名取自原神。本文描述**已经实现**的整体结构；各组件的细节见同目录下的其他文档，尚未实现的功能见 [`plan/`](../plan/)。

## 部署角色

| 角色 | 职责 |
|---|---|
| **交易主机** | 运行 `market_data_provider`、策略进程和可选的 `market_data_recorder`。**磁盘上不存 API Key**，启动时向 Phanes 取。 |
| **控制主机** | 运行 Phanes、ClickHouse 和 Grafana：发放 API Key、接收进程/延迟指标并提供看板。 |
| **基准主机（可选）** | 只测量系统内部延迟，不参与交易。 |

下图是部署示意：交易进程与控制进程可以分处不同主机。

```text
+-- trading host --------------------------------------------+
| market_data_provider --shared memory rings--> strategies   |
| fetches API keys from Gnosis at startup                    |
| the provider and every strategy report their process       |
| metrics to Phanes Celestia                                 |
+----+-------------------------------------------------------+
     | HTTPS; Noise_IK end to end, Cloudflare sees only ciphertext
     v
 Cloudflare --tunnel--> cloudflared
                             |
+-- control host ------------v-------------------------------+
| phanes (127.0.0.1:8888)                                    |
|   POST /gnosis    releases API keys                        |
|   GET  /celestia  receives process metrics                 |
|   GET  /info      liveness check                           |
+------------------------------------------------------------+
```

## 代码结构

一个 Cargo workspace（edition 2024，resolver 3）。根目录的 `Cargo.toml` 同时是 `teyvat` package，**定义系统里所有的二进制**，`cargo build --release --bins` 一条命令全部构建。构建其中任何一个二进制都会编译全部 crate。

| 目标 | 源码 | 部署位置 |
|---|---|---|
| bin `phanes` | `src/bin/phanes.rs` | 控制主机 |
| bin `market_data_provider` | `src/bin/market_data_provider.rs` | 交易主机 |
| bin `latency_analyzer` | `src/bin/latency_analyzer.rs` | 交易主机 |
| bin `latency_baseline` | `src/bin/latency_baseline.rs` | 不部署；开发或基准主机运行 |
| bin `market_data_recorder` | `src/bin/market_data_recorder.rs` | 交易或采集主机 |
| bin `strategy_scaffold` | `src/bin/strategy_scaffold.rs` | 不部署；开发用策略执行脚手架，已连接 Binance 私有回报流但不解析事件 |
| bin `random_strategy` | `src/bin/random_strategy.rs` | 不部署；只在 demo 环境运行的随机下单策略，验证 place/cancel 请求并收集应答 |
| bin `affinity_validator` | `src/bin/affinity_validator.rs` | 不部署；在要验证的目标裸机上运行 |
其余代码都在 `crates/` 下的库里：

| Crate | 说明 | 文档 |
|---|---|---|
| `phanes` | 总控：Gnosis 发放 API Key，Celestia 接收进程监控数据和策略延迟报告 | [`phanes.md`](phanes.md) |
| `market_data_provider` | 连接交易所，标准化行情，经共享内存发布给策略 | [`market_data_provider.md`](market_data_provider.md) |
| `morax` | 所有策略与行情消费者共用：`strategy.toml` 配置、ProviderSession、KlineHistoryClient、订单状态机、无锁 SPSC 跨核队列、Sans-I/O 热路径引擎（`MarketDataConsumer` 与双热核 `Strategy` 执行框架）、本地控制 API 和基于共享 WebSocket 层的交易所下单与私有回报流 | [`order.md`](order.md)、[`strategy_framework.md`](strategy_framework.md) |
| `layline-testing` | 只给测试用的源码检查：模块循环、import 分组、格式串；不是生产依赖 | — |
| `irminsul` | 世界树：ClickHouse 客户端和配置 | 本文下一节 |
| `layline` | 地脉：各 crate 共用的代码 | 本文下一节 |

部署文件（脚本、systemd unit、配置模板）在顶层 [`deploy/`](../deploy/README.md)，crate 里只有代码。

## irminsul（世界树）

数据库的公共代码：`IrminsulConfig` 是 ClickHouse 连接（`url`、`database`、`user`、`password`），加载时校验（只允许 http/https，明文 http 只能到回环地址，URL 不能带凭据、路径、query 或 fragment，数据库名必须是标识符；错误只引用 URL 的 origin）。Phanes 把它作为 `phanes.toml` 的 `[irminsul]` 表读取，market_data_recorder 则从命令行 `--irminsul-config` 指定的单独 chmod 600 TOML 文件读取。`IrminsulClient` 用官方 `clickhouse` crate 建客户端，关闭 schema 元数据校验，提供 `insert`、`check_health` 和 `run_health_probe(period)`；Phanes 以 30 秒间隔运行健康探测；`fsync_after_insert = 1` 是表级设置，写在服务的建表语句里，不能当查询设置传给客户端。只有 release 构建的 Phanes 创建它（debug 构建跳过连接、探测和写入，只打印 Celestia 样本），market_data_recorder 在所有构建里都用它写库。插入失败和健康探测失败每次都会 warn，带表名或原始错误；健康状态变化时另记 reachable / unavailable。表结构和行类型归使用它的服务。

## layline（地脉）

只有**当前**被两个及以上 crate 用到的代码才放进 layline；只有一个 crate 用到的代码留在那个 crate，等第二个使用者出现再移进来。各客户端（market_data_provider 与策略）共用 `gnosis::client`（`GnosisClientConfig` 和 HTTP 客户端 `GnosisClient`）和 `celestia::client::CelestiaClientConfig`（`[celestia_client]`）；Phanes 只用协议的服务端，不用这两个客户端配置。同类配置和协议放在一起。layline 是一个 crate，不用 feature 拆分。顶层模块：

- **行情契约**：`types`（一个类型一个文件：`Instrument`、`InstrumentRule`、`InstrumentRules`、`Topic`、`SpeedMode`、`FixedDecimal`、`Bbo`、`Trade`、`OrderBook`、`Price`、`Kline` 等；`SpeedMode`（`low_speed` / `high_speed`）由服务是否配置 `[affinity]` 决定，provider 与策略必须一致；线上行情价格与数量使用 `FixedDecimal(i64)` 固定 $10^{-8}$ 十进制缩放，行情消息结构体全部 `#[repr(C)]`；`InstrumentRule` 是每个 instrument 的 price/quantity step、min quantity、min notional 和交易所 symbol，`InstrumentRules` 是它的 `HashMap`，见 [`market_data_provider.md`](market_data_provider.md)）、`shared_memory`（全局 SPMC 定长槽 Seqlock ring：文件格式含 `speed_mode: AtomicU8`、`MarketDataReader`、`PollOutcome`、`MarketDataWriter`）、`provider_api`（行情服务对策略的 HTTP 契约）。
- **Phanes 协议**：`noise`（Noise_IK 加密层：客户端在消息 1 里带上自己的公钥，服务按公钥认出客户端；公钥和私钥一样放在 `SecretBox` 里）、`gnosis`（目录：`mod.rs` 是协议的服务端和客户端两半，两端不会走样，以及 Phanes 能发放的全部 gnosis 的 `GnosisId` 枚举；`client.rs` 是客户端的配置表 `GnosisClientConfig`（`[gnosis_client]`）和 HTTP 客户端 `GnosisClient`，MDP 和策略共用；每个交易所一个文件放它的 key 类型，如 `gnosis/binance.rs`。每个 id 对应一个 `deny_unknown_fields` 的 key 类型，如 `BinanceApiKey { api_key, secret_key }`、`BinanceSbeApiKey { api_key }`；`Gnosis` trait 由类型给出它的实盘和 demo id，客户端按类型取 gnosis，不会配错 id，收到的 gnosis 直接按该类型解析。新增一种 gnosis 要改这里和 Phanes 的 `[gnoses]`，并重新部署 Phanes 和用到它的服务）。
- **Celestia**：`celestia`（`mod.rs` 是协议：Noise 握手的 `Initiator` / `Responder`、`Session`、`Batch`、`Sample`、`Ack`；`Batch.samples` 的每一项是 `Sample::Process(ProcessMetrics)` 或 `Sample::Latency(LatencyReport)`；`client.rs` 是上报端：`[celestia_client]` 配置表 `CelestiaClientConfig`、`ReporterConfig`、async 任务 `run_celestia_reporter`、`spawn_reporting`），Phanes 用协议的服务端那一半，market_data_provider 和所有通过 framework 运行的策略用上报端。策略一个窗口的延迟报告类型和打印格式在 `celestia::latency`；steal 的采样在 latency_analyzer binary 内联的 `steal` 模块。
- **进程监控**：`process_metrics`（`run_process_monitor(interval, sample_sender_option)` 是一个 async 任务，由各进程 spawn 到自己的 tokio runtime 上：每个间隔读一次本进程的计数器、打两行 info 日志，有 sender 时再把 `ProcessMetrics` 经 `From` 转换后交出去，所以同一条 channel 也能运延迟报告；供上报 Phanes Celestia。见下文「进程监控」和「线程模型」）。
- **WebSocket**：`websocket`（MDP 和策略共用的异步连接层：`WebSocketClient`、`TungsteniteClient`、`WebSocketConnection`、`Heartbeat`、`Keepalive`、`WebSocketTarget`、测试用 mock venue；`WebSocketTarget` 把实际 URL 放在 `SecretString` 里并单独保存日志 URL；每个连接都启用内核接收时间戳，读取方决定是否使用这些字段；`EndpointSet` 和 topic 订阅逻辑留在 MDP）。
- **服务基础设施**：`config`（`LogUrl`：让配置用 `#[derive(Debug)]` 也能把 URL 打成一行）、`bark`（Bark 加密推送和 `Notifier`：release 构建走 Bark，debug 构建打日志）、`secrets`（读取权限必须为 600 的密钥文件；`read_secret_toml` 读取并解析 600 的 TOML 配置，解析错误不引用原文）、`logging`（`init_tracing`）、`build`（`RELEASE_BUILD`、`build_profile`、`GIT_COMMIT_HASH`：layline 的 `build.rs` 在编译时执行 `git rev-parse HEAD` 写入，解析 `HEAD` 指向的具体分支 ref 文件并在 `HEAD`、当前分支 ref 文件或 `packed-refs` 变化时重跑，支持带 `/` 的分支名；不反映未提交的改动，不在 git 仓库里构建会失败）、`time`（`CLOCK_REALTIME` 墙钟时间与 Linux vDSO `CLOCK_MONOTONIC` 单调时间、交易所时间戳的毫秒/微秒换算、`NANOSECONDS_PER_SECOND`、`/info` 的时间格式、可注入的 `Clock`/`RealClock`）、`http`（各 HTTP 客户端共用的请求超时 `REQUEST_TIMEOUT` 和重试退避常量 `INITIAL_RETRY_DELAY` / `MAX_RETRY_DELAY`）、`utils`（各服务共用的 HTTP 响应辅助：`json_response` 把响应体经 `serde_json::to_value` 转成 `serde_json::Value` 后返回 `Json<Value>`，利用 `Value` 默认的 `BTreeMap` 让每个对象的 key 递归按字母序输出；响应体都是普通数据，序列化失败视为代码 bug）、`rate_limit`（交易所 REST 与发单共用的限速契约 `RateLimiter` 以及 `FixedWindow` / `SlidingWindow` 两种实现：纯同步、与 async/Tokio 无关、时间统一使用 `std::time::Instant`；固定窗口对齐到绝对窗口边界，两者都只放行交易所文档容量的 95%，允许 `weight <= capacity`，超限时返回最早能放行的 `Instant`；共享访问经 `try_acquire_at` / `try_acquire` 走 mutex，独占访问（`&mut self`，如策略热核心 1）可经 `check_at` / `try_acquire_mut_at` 零锁检查与扣减；等待由调用方做）、`rest`（交易所 REST 的限速客户端 `Client`：每个 host 一个 `RateLimiter` 预算，请求前将 `tokio::time::Instant` 与 `std::time::Instant` 互转并等待额度；429/418 说明 limiter 记账有 bug，记 error 并 panic；`Host`、`HostBudget`）、`backoff`（指数退避）、`shutdown`（`shutdown_signal` 等待 SIGINT 或 SIGTERM，返回 `ShutdownSignal`；各服务共用）。
- **CPU 亲和性**：`affinity`（`CoreId`、`CpuSet`、从 sysfs 读取的 `Topology`——在无 `/sys/devices/system/node` 的 `CONFIG_NUMA=n` 单路内核上自动回退到单一 node 0、布局校验和亲和性应用；见 [`affinity.md`](affinity.md)）。
- **`testing`**：所有 crate 的测试共用的 fixture（`test_keypair`、`test_instrument`、`test_topic`、`test_bbo`、`test_trade`、`MockClock`、`write_secret_file`），以及 `websocket::testing` 的 mock venue。两者都通过 `#[cfg(any(test, feature = "testing"))]` 门控，只在各 crate 的 `[dev-dependencies]` 启用 `layline` 的 `testing` feature，生产二进制在编译期完全看不到测试代码。三个源码检查（模块循环、import 分组、格式串）在独立的 dev-dependency crate `layline-testing` 里，用 `syn`、`toml` 解析源码，只在测试时编译。`MarketDataWriter` 同理：只有行情服务的交易所 worker 会创建它。

## 公共约定

- **配置**：每个服务的配置来自权限 600 的 TOML 文件（经 `layline::secrets::read_secret_toml` 读取），不读环境变量。策略共用 `strategy.toml` 的格式；market_data_recorder 的 ClickHouse 连接放在另一个文件里，用 `--irminsul-config` 传入。
- **日志**：只用 `tracing`；二进制调用一次 `layline::logging::init_tracing()`，并持有返回的 guard 直到退出（drop 时 flush）。每行是 `时间 级别 文件:行号: 消息`，不打印模块路径（文件和行号已经定位）。和交易所之间的每条控制请求及其应答都记日志，负载按 jq 风格（`serde_json::to_string_pretty`）多行打印；行情数据帧不逐条记录（每秒上千条），只在解析失败或意外时记。每个服务启动时先以 info 打印构建类型和 commit（`debug build of commit <hash>`），配置 `load` 成功后再打印整份配置（多行 `Debug`，`{:#?}`）；公钥、私钥、gnosis 和 Bark 凭据都是 `secrecy` 类型，打印为 `[REDACTED]`。配置里的 URL 用 `LogUrl`（`Debug` 打印为一行），topic 集合用 `SortedTopics`（按 `Display` 排序、每行一个），其余配置类型直接 derive `Debug`。相关 config 测试会检查配置的 `Debug` 输出（包括密钥脱敏、URL 一行和 topic 排序）。
- **推送**：release 构建通过 Bark 推送到手机，缺少 `[bark]` 配置就拒绝启动；debug 构建不需要 Bark，推送改为 `info!` 日志。
- **时间**：对外协议（Gnosis、Celestia、ClickHouse、交易所签名及交易所时间戳对比）使用 `layline::time::get_current_timestamp_nanoseconds()`（`CLOCK_REALTIME`，`NonZeroU64` 纳秒）；进程内部与跨进程共享内存的延迟和耗时测量统一使用 `layline::time::get_monotonic_timestamp_nanoseconds()`（Linux vDSO `CLOCK_MONOTONIC`，`NonZeroU64` 纳秒），免疫 NTP 回拨；热路径只用整数，不格式化日期。

## 进程监控

`layline::process_metrics` 监控**本进程**。它不开线程：`run_process_monitor` 是一个 async 任务，由进程 spawn 到自己不在热路径上的 runtime 上（见「线程模型」）。间隔来自服务配置文件：market_data_provider 和策略是 `celestia_report_interval_seconds`（在 latency_analyzer 里它也是延迟窗口），Phanes 是 `process_metrics_interval_seconds`（只用于本地日志），都是 `NonZeroU64`；第一次读数只打底，之后每个间隔打两行日志：

```text
process metrics: cpu 99.8%, memory anon 6.0 MiB / file 9.0 MiB / shmem 16.0 MiB, 3 threads, 12 fds, context switches 2.1/s voluntary / 0.4/s involuntary, tcp received 912 B/s / sent 300 B/s, sampled in 85 µs
thread metrics (cpu, voluntary/involuntary context switches per second): latency_analyzer#1234 99.7% 0.0/0.3; latency-report#1235 0.0% 0.1/0.0; ...
```

这些读数全部来自 Linux 的 `/proc` 和 `getsockopt(TCP_INFO)`，别的平台没有对应接口：非 Linux 上 `run_process_monitor` 启动时打一条 warn 说明本平台不报数，然后空着不再采样；`ProcessMetrics` 等类型照旧存在，调用方不需要判断平台。生产环境是 Linux，那里的行为就是下表。

| 指标 | 来源 | 说明 |
|---|---|---|
| 进程 CPU | `/proc/self/stat` 的 utime + stime | 100% 为一个核；含已退出的线程。USER_HZ 固定 100，分辨率 10 ms |
| 内存 | `/proc/self/status` 的 `RssAnon` / `RssFile` / `RssShmem` | 以 KiB 存为 `u32`（与 `/proc` 的单位相同，不损失精度，上限 4 TiB）。三者之和即 RSS。分开报是因为 `/dev/shm` 里的 ring 是共享页，行情服务和每个映射它的策略都会再算一遍 |
| 线程 CPU、上下文切换 | `/proc/self/task/<tid>/stat` 和 `status` | 进程级的上下文切换是现存线程之和（`/proc/self/status` 里的只算主线程）。非自愿切换高说明线程被抢占 |
| fd 数 | `/proc/self/fd` | 含监控列目录时自己占的那一个 |
| TCP 收发 | 遍历 `/proc/self/fd` 中的 socket fd，直接调用 `getsockopt(IPPROTO_TCP, TCP_INFO)` | 进程口径、只查本进程打开的 socket，O(本进程 socket 数)，零堆分配、不扫描内核全局 TCP 哈希表。收取 `tcpi_bytes_received`，发送取 `tcpi_bytes_acked`（对端已确认，不重复计算重传；SYN 和 FIN 各多算 1）；非 TCP socket 返回错误自动跳过，两次采样之间建立又关闭的连接看不到 |
| 采样耗时 | 读数前后的 `Instant` | 监控自身每次的开销，通常在几十至百余微秒量级 |

速率和百分比都是 `f32`：监控用七位有效数字足够，发送时比 `f64` 省一半。

`ProcessMetrics`、`ThreadSample` 和 `MemoryUsage` 是公开的、可 serde 序列化，Celestia 直接发送它们。时间字段取 ClickHouse 存储它们的单位：`timestamp_seconds: NonZeroU32` 是读数结束时刻的 Unix 秒（UTC），对应 `DateTime('UTC')`（存储即 UInt32 Unix 秒，入库无需转换；`NonZero` 让 serde 拒绝全零的时间戳）；`sampling_duration_microseconds: u32` 对应 `UInt32`。

有 sender 时，`run_process_monitor` 用 `try_send` 交出样本，从不等待接收方：接收方没取走上一个样本，就丢弃这个并 warn。

这些读取由内核在内存里现场生成，不拿其他线程会持有的锁（不读 `smaps`，它要拿 `mmap_lock`）。每次读取会占住所在 runtime 的 worker 1–3 ms，所以监控任务不放在热路径上。读取失败只 `warn!` 并跳过这个间隔，不让进程退出。唯一的例外是两次读数之间单调时钟没有前进：这说明机器本身坏了，监控任务 panic；三个服务的 panic hook 都会让整个进程退出（tokio 只会结束 panic 的那个任务，但 hook 先于它运行）。线程在被列出后退出、fd 在被列出后关闭都属正常，直接跳过。

Phanes、market_data_provider 和所有通过 framework 运行的策略都在加载配置后立即启动监控；Phanes 在装好 panic hook 之后才启动，监控任务 panic 时和其他 panic 一样推送并退出。market_data_provider 和 framework 策略把进程样本交给 `layline::celestia::client` 上报给 Phanes（见 [`phanes.md`](phanes.md)「Celestia 简化版的现状」），Phanes 写 ClickHouse 后才回 ack；release 构建的 latency_analyzer 还发送延迟报告，debug 构建不发送延迟样本。

## 线程模型

每个进程只为两类工作单独开线程：**数据与执行线程**（只读消费者与交易策略的主线程 `poller` 消费共享内存 ring；交易策略另有一个 `execution` 执行线程承载下单与私有流 WebSocket；market_data_provider 每个交易所的每个 worker 组一个 worker 线程，组数由配置的 CPU 列表决定，未配置时一组；`MarketDataWriter` 是独占裸映射的 `!Send` 写端），以及 `tracing-appender` 的日志写线程。其余工作都是 tokio 任务，放在进程已有的、不在热路径上的 runtime 上：

| 进程 | 承载其余工作的 runtime | 上面的任务 |
|---|---|---|
| Phanes | 服务本身的多线程 runtime | HTTP 服务、推送、进程监控 |
| market_data_provider | `#[tokio::main]` 的 runtime | HTTP API、coordinator、租约、进程监控、Celestia 上报，以及 Binance 的 depth 快照、告警和 WebSocket 主机名解析 |
| latency_analyzer | framework 的 `non-hot-path` runtime | 订阅和 resubscribe、控制 API、延迟窗口定时器、行情快照打印、进程监控、Celestia 上报、信号退出（不拉取交易密钥，不建交易所连接） |
| market_data_recorder | framework 的 `non-hot-path` runtime | 订阅和 resubscribe、控制 API、ClickHouse 批量写入及失败重试、K 线历史拉取、进程监控、Celestia 上报、信号退出（不拉取交易密钥，不建交易所连接） |
| 交易策略（`strategy_scaffold` / `random_strategy` 等） | framework 的 `non-hot-path` runtime | 订阅和 resubscribe、控制 API、DNS 解析、Phanes Gnosis 密钥获取、进程监控、Celestia 上报、信号退出 |

layline 里的组件（如 `run_process_monitor`）只提供 async 任务，不自己开线程或 runtime，由进程决定放在哪里。加功能时加任务，不加线程。

未配置 `[affinity]` 时进入 **`low_speed` 模式**（适用于低频策略与小规格 VPS）：不绑核、不忙轮询；provider 的交易所 worker 与策略 `execution` 线程在空闲时休眠于 `epoll` / `Notify`，策略主线程排空共享内存 ring 和内部队列后休眠 `10 ms`，线程由内核调度器在所有可用 vCPU 间共享。配置 `[affinity]` 时进入 **`high_speed` 模式**：每个进程的 `housekeeping` 集合承载上表这些线程和 runtime 的全部线程，只有两类例外：provider 的所有受支持交易所的每个 worker 线程，以及策略的 `poller` 主线程和（交易策略必填的）`execution` 线程，各自绑到一个独占 CPU 并全速忙轮询。同机 provider 与所有策略必须同为 `low_speed` 或同为 `high_speed`。配置、校验、忙轮询的实现和 NUMA 规则见 [`affinity.md`](affinity.md)。

## 质量检查

每条检查的命令、CI 位置和工作区 lint 见 [`AGENTS.md`](../AGENTS.md)「Commands」「Coding
standards」。源码检查本身在 `layline-testing`：`assert_acyclic_modules`（顶层模块无循环 import）、
`assert_grouped_imports`（标准库 → 第三方 → 本仓库，空行分隔）、
`assert_consistent_format_strings`（一个字符串字面量里不同时用位置和具名占位符，检查
`build.rs`、`src`、`tests`，跳过注释）。
