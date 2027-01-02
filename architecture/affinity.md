# 运行模式、CPU 亲和性与忙轮询

系统通过配置文件中是否出现 `[affinity]` 表，在进程启动时静态确定运行模式（`layline::types::SpeedMode`），不支持运行中切换：

- **低速模式（`low_speed`，省略 `[affinity]`）**：面向低频策略与核心紧张的云主机（如 2–4 vCPU VPS）。不绑核、不忙轮询：provider 的交易所 worker 与交易策略的 `execution` 线程在空闲时休眠于 `epoll` / `Notify`，策略主线程（`poller`）排空共享内存 ring 与 SPSC 队列后休眠 `10 ms`（`morax::poller_hot_core::LOW_SPEED_POLL_INTERVAL`），空闲 CPU 占用远低于 1%。
- **高速模式（`high_speed`，配置 `[affinity]`）**：面向裸机低延迟交易。用 CPU 绑定、忙轮询和 NUMA 放置降低唤醒与调度延迟。VPS 上不启用：宿主调度造成的长尾不是 guest 内的忙轮询能解决的，实例的 CPU 数量也可能连独占热核都做不到。

同一台机器上的 provider 和所有策略**必须处于同一种运行模式**（低速配低速、高速配高速），通过三层防线强制保证：
1. **部署前**：`affinity_validator` 拒绝高速与低速混搭的配置组合；
2. **HTTP 契约**：`/subscribe`、`/resubscribe`、`/unsubscribe`、`/k_line_history` 均携带 `speed_mode`，不一致直接返回 `400 Bad Request`（行为与 `demo` 校验一致：首次 `/subscribe` 失败退出，运行中 `/resubscribe` 触发 `panic!`）；
3. **共享内存头**：每个 ring 的 `RingHeader`（Cache Line 0）写入 `speed_mode: AtomicU8`，`MarketDataReader::open` 及 `epoch` 变化时都会校验，防止热重启切换模式后策略继续读错模式的 ring。

亲和性实现集中在 `layline::affinity`，配置在各服务的 TOML 里，`affinity_validator` 在目标机器上检查组合后的布局。

## 配置

`market_data_provider.toml` 和每个策略的 `strategy.toml` 都可以有可选的 `[affinity]` 表。省略这张表时进入 `low_speed` 模式；配置这张表时进入 `high_speed` 模式。

```toml
# market_data_provider.toml（high_speed 模式）
[affinity]
numa_node = 0
housekeeping = "0,5-13,28,33-41"

[affinity.exchange_workers]
Binance = [1, 4]   # two worker groups: BBO, and all other market data
OKX = [5]          # every supported exchange must have dedicated hot CPU(s)
```

```toml
# strategy.toml（high_speed 模式：只读消费者必填 poller、禁止 execution；交易策略必填 poller 和 execution）
[affinity]
numa_node = 0
housekeeping = "0,5-13,28,33-41"
poller = 2
execution = 3
```

- `numa_node` 必填；配置里的全部 CPU（housekeeping 和热线程）必须在这个 node 上。
- `housekeeping` 必填，语法和 `taskset` 的 CPU 列表相同（`0-3,8,10-12`），不能为空。它是本进程普通线程（tokio 线程、日志线程和 tokio 按需创建的 blocking 线程）的默认集合；配置的 worker、poller 和 execution 会在启动后再收窄到自己的 CPU。首次订阅 SBE 时由 worker 发起的 key HTTP 请求是例外，见下文。
- provider 的 `exchange_workers` 必填，把每个交易所名映射到一个有序的逻辑 CPU 数组（如 `[5]`、`[1, 4]`，不接受裸整数，且不允许重复 CPU）。高速模式下必须为 `layline::types::Exchange` 枚举里的**每一个**受支持交易所分配至少一个热 CPU（缺任一交易所时 `MarketDataProviderConfig::load` 报错，provider 在启动时直接退出），不留未绑核的交易所 worker。每个数组最多 3 个 worker，元素顺序对应分片序号：2 个 worker 时索引 0 为 BBO、索引 1 为其余行情；3 个 worker 时拆成 BBO、成交与盘口、价格与 K 线三组，因此每个 ring 仍只有一个写者。没有“只绑不忙”的模式。
- 策略或消费者的 `poller` 必填，是热核心 1（忙轮询共享内存行情 ring 并运行策略状态机的主线程）独占的逻辑 CPU；交易策略在高速模式下同时**必填** `execution` 作为热核心 2（运行下单连接与私有回报流并忙轮询 SPSC 命令队列的执行网关线程）独占的逻辑 CPU。只读消费者（`latency_analyzer`、`market_data_recorder`）没有执行网关线程，配置 `execution` 会在启动时被拒绝。
- 一个热 CPU 不能出现在 `housekeeping` 里，它的 SMT 兄弟也不能；两个热角色不能共享一个物理核；配置的 CPU 必须是该 node 上的在线 CPU，并且在该进程当前允许的 CPU 集合（`sched_getaffinity`）里（例如服务被 systemd 的 `CPUAffinity` 或 `taskset` 收窄后，把热核排除在外就会在这里拒绝启动）。校验在每次服务启动时做，失败时服务拒绝启动。
- 同一台机器上 provider 和所有策略必须使用同一个 `numa_node`，各自的热 CPU 不能重叠，任何服务的 `housekeeping` 不能包含其它服务热 CPU 的兄弟核。这些跨进程规则单份配置校验不了，由 `affinity_validator` 检查。

例如，在一个有 4 个可用 CPU 的 NUMA node（通常就是一颗 CPU socket）上，可以把 provider 的三个 worker 放在 CPU 1、3、4，把 `latency_analyzer` 的 `poller` 放在 CPU 2；provider 与 analyzer 使用同一个 `numa_node = 0` 和同一份 `housekeeping = "0,5-13,..."`，并确保热核的 SMT 兄弟不在 housekeeping 里。也可以把 worker 列表缩短为一个或两个，把腾出的 CPU 给策略的 `poller` / `execution`。

**同一台机器上的 provider 和所有策略必须落在同一个 NUMA node 上**，这也是 `affinity_validator` 检查的跨进程规则。不能把 provider 和策略分到不同 node：共享内存 ring 和策略堆会变成跨 node 访问，内存延迟会明显变差。每个服务进程的所有线程都限制在声明的 NUMA node 上，所以 ring 页（由 provider worker 在打开 ring 时通过 `posix_fallocate` 预分配）、策略的直方图和进程堆都在该 node 上；不需要 `numactl --membind`。

如果在同一台机器上整体修改 `numa_node`（例如把所有服务迁到另一颗 CPU socket），`/dev/shm` 里已有的 ring 页不会自动迁到新 node；必须先停掉 provider 和所有策略，删除对应 ring 文件再启动，让页面在新 node 上重新分配。这不是允许跨 node 运行，只是迁移时的清理步骤。

## 应用

1. 服务在创建新的 runtime 之前调用 `apply_affinity`：读 `/sys/devices/system/node/node*/cpulist`（无该目录的 `CONFIG_NUMA=n` 内核回退为单一 node 0）和每个 CPU 的 `thread_siblings_list`，校验布局，然后用 `sched_setaffinity` 把当前进程**已经存在的线程**（调用线程和 `tracing-appender` 日志线程）设到 `housekeeping` 集合。之后创建的 runtime worker 和 blocking 线程继承调用线程的亲和性。provider 二进制在同步入口读完配置后、进入 `#[tokio::main]` 之前调用 `MarketDataProviderConfig::apply_affinity`；策略在 `StrategyNonHotPathRuntime::start` 创建 `non-hot-path` runtime 之前调用 `StrategyConfig::validate_and_apply_housekeeping_affinity`。
2. provider 的交易所 worker 在第一次订阅时才创建；它从 main runtime 的 housekeeping 线程继承 housekeeping 亲和性，在自己的线程入口立刻收窄到配置的 CPU，然后把 current-thread runtime 的 `event_interval` 设为 1，并 spawn 一个永远 ready 的 `keep_worker_awake` 任务。该 runtime 因此不会 park，socket 读取不再经过 guest 的 idle/C-state 路径；这个线程在 worker 存在期间占用大约一个物理核。`ExchangeWorker::run` 的最后一个策略离开后线程和 runtime 都 drop，忙轮询随 worker 消失，不需要单独的门控。
3. 策略的 `StrategyNonHotPathRuntime::start` 在创建 `non-hot-path` runtime 之前执行 housekeeping；这个 runtime 的线程和 `tracing-appender` 都继承 housekeeping。主线程在后台 runtime、reader 和计时器都建好之后、进入 ring 轮询循环之前才绑到 `poller` 的 CPU；交易策略的 execution 线程在创建自己的 runtime 后绑到 `execution` 的 CPU。
4. 非热任务不放在热线程上。Binance 的现货 depth 快照任务和连续失败告警由 `ConnectorContext.background_runtime`（provider 的 background runtime `Handle`）spawn；WebSocket 连接的主机名解析也在这个 handle 上做，避免 Tokio 的 blocking DNS 线程从热线程派生并继承热亲和性。SBE key 的首次获取仍在 worker 的 subscribe 控制流程里，是订阅时的一次性动作，不在消息热路径上；那一次 HTTP 请求可能让 Tokio 的 blocking DNS 线程从 worker 派生，但只在首次订阅 SBE 时发生。

## 校验工具

`affinity_validator` 读取 mdp 和策略的配置，在它运行的机器上检查单个配置和组合布局；它只校验，不改线程亲和性，也不连接任何服务。

```bash
cargo run --release --bin affinity_validator -- \
  --market-data-provider /etc/market_data_provider/market_data_provider.toml \
  --strategy /etc/latency_analyzer/strategy.toml \
  --strategy /etc/market_data_recorder/strategy.toml
```

- 读的是真实的服务 TOML（权限 600，和使用它们的服务一样），因此配置里的 URL、key 等也会被正常解析；`--market-data-provider` 必填，`--strategy` 至少给一个。它检查的在线 CPU 和允许 CPU 集合来自运行校验器的这个进程；服务以更窄的 cpuset 启动时，应以那个 cpuset 运行校验器，或让校验器至少和服务看到同一个集合。
- 同时校验所有输入配置的 `speed_mode` 一致性与各策略角色约束（只读消费者禁止 `execution`，高速交易策略必填 `execution`）：出现高速与低速混搭时直接报错返回失败；如果所有输入都是 `low_speed`（均无 `[affinity]`），打印提示后返回成功。高速组合校验通过后打印每个服务的 node、housekeeping 和热角色，以及 `affinity is valid on this host`。
- 校验的规则与启动时相同，外加跨进程检查。它不能发现没有传进来的进程仍可能在热核上运行；宿主机层面的隔离不在它的范围里。

## 宿主机层面

`isolcpus`、`nohz_full`、`rcu_nocbs` 和 IRQ 亲和性是裸机上的独立一层，需要改内核启动参数并重启，不在服务的 TOML 里。启用时按目标机器的 CPU/NUMA/SMT 拓扑选择热核和 housekeeping，并确认内核支持 `CONFIG_NO_HZ_FULL=y` 和 `CONFIG_RCU_NOCB_CPU=y`，没有 `irqbalance` 覆盖 IRQ 亲和性；VPS 不启用。只做服务的绑核和忙轮询、不做内核隔离时，热核仍会收到定时器中断和每 CPU 内核线程，空闲的后台进程也可能显式绑上去。
