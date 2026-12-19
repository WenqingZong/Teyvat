# 延迟计划

状态：绑核、忙轮询和开发机上的内核隔离已经实现（见 [`architecture/affinity.md`](../architecture/affinity.md) 和 [`architecture/latency_progress.md`](../architecture/latency_progress.md)），其余提速方向未实现，动手前需要先讨论，标 **【待定】** 的需要先确认。这些方向原本依据 2026-11-10 在本地开发机、旧 Tokyo（Oracle 免费 ARM 机）和 Osaka 的实测得出；Tokyo 已换成 Contabo 的 AMD VPS，旧机的数字不再适用，动手前要先在**新的 Tokyo 上重新实测**。测量方式见 [`architecture/latency_analyzer.md`](../architecture/latency_analyzer.md)；口径：**provider** = 行情服务从内核收到数据到序列化之前，分解为 provider_wait / provider_decode / provider_parse / provider_queue；**transport** = 序列化、写进 ring 到策略读到；**strategy_parse** = 策略读到到开始记录延迟；internal = provider + transport + strategy_parse（详见 [`architecture/market_data_provider.md`](../architecture/market_data_provider.md)「时间戳」）。

## 1. 提速方向（按预期收益和代价排序，每项先在 Tokyo 实测再决定是否保留）

### 1.1 ring 预先映射【待定】

- **做法：** 写端和读端打开 ring 时，用 memmap2 的 `MmapOptions::populate()`（`MAP_POPULATE`）一次性映射全部页面，写端那一侧会同时分配 tmpfs 页。**预期：** 消除 ring 写满一圈之前的预热期（新映射的页在第一次写入时才分配，写端和读端都要处理缺页，这段时间 transport p99 偏高），重启后立即进入稳态，transport p99 回落到稳态水平。**验证：** 在 Tokyo 重启两个服务后，前 4 个窗口的 transport p99 应与稳态相同。
- **代价：** 每个 ring 打开时多花一次 8 MiB 的映射（毫秒级，不在热路径上）；每个策略最多 64 MiB 的 `/dev/shm` 从按需分配变成立即占用。Tokyo 的 12 GB 内存没有问题，Osaka 只有 1 GB，要算一下余量。
- **后续可选：** ring 放到大页上（Tokyo 的 `/dev/shm` 现在不用大页，`shmem_enabled` 是 never），8 MiB 只占 4 个 2 MiB 页，进一步减少 TLB miss；需要改系统配置，收益要等 1.1 做完后再测。

### 1.2 生产裸机上的内核隔离【待定】

- **已实现：** provider 的每个交易所 worker 可绑定到独立逻辑 CPU 并忙轮询，策略/recorder 的 ring poller 可绑定到自己的逻辑 CPU，其他线程由每个服务的 `[affinity]` 收到同一个 NUMA node 的 `housekeeping` 集合；`affinity_validator` 检查跨服务的 node、SMT 兄弟和热核冲突。开发机上的 `isolcpus` / `nohz_full` / `rcu_nocbs` / `irqaffinity` 也已启用并实测，见 [`architecture/latency_progress.md`](../architecture/latency_progress.md)。
- **VPS 结论：** 不启用。Osaka（2 vCPU、同一个物理核的两个 SMT 线程）上忙轮询没有降低 `wait`，反而把 steal 和抢占推高；Tokyo（6 个独立物理核）上忙轮询把单 topic provider p50 从约 462 µs 降到约 218 µs，但 p99 仍约 24 ms，来自宿主/KVM 调度，不是 guest 内能修的。VPS 上只保留默认的睡眠 worker。
- **待做：** 把同样的内核启动参数（热 CPU 及其 SMT 兄弟的 `isolcpus`、`nohz_full`、`rcu_nocbs`，以及 IRQ affinity）部署到生产裸机；开发机已经完成。每台机器需要按自己的 CPU 拓扑重新选择热核和 housekeeping，并运行 `affinity_validator`。**验证：** 在目标裸机上对比绑核+忙轮询加不加隔离的 p99.9、per-thread 非自愿上下文切换和 `max`。这一层不在服务 TOML 里。

### 1.3 现货 trades 帧整帧发布【待定】

- **第一步只测量：** 先统计 SBE trades 帧每帧有多少笔成交，以及每笔从出 `pending` 到写完 ring 的耗时。**做法：** 如果一笔一笔处理确实是尾部变长的原因，就降低每笔的成本，例如同一帧的成交在一次循环里连续发布，不再每笔都回到 `select!`；具体形状和 `ExchangeConnector::next_event` 的接口一起讨论（见 [`market_data_provider.md`](market_data_provider.md)「代码里的 TODO」）。**预期：** 现货 Trade 的 provider p99 降到其他 topic 的水平。

> **背景（代码事实）：** SBE 的一个 trades 帧带多笔成交，它们共享同一帧的 kernel_receive、user_space_receive、decode_start 和 tls_decoded 时间，之后逐笔进入 `pending`，各自的 parsed 和 write 时间不同，所以帧里越靠后的成交等得越久，这是真实延迟而不是测量误差。每帧有多少笔成交、每笔的处理成本是多少，都还没测。

### 1.4 自研定长槽 ring（长远）

见 [`market_data_provider.md`](market_data_provider.md)「用自研的定长槽 ring 替换 bcast」。是否动手，以 `poll_fan_out` 和 `codec` 两个 bench 的结果为准，最好在 Tokyo 上重跑这两个 bench（旧机上 transport 已不是大头）。

## 2. 以后做对比时的口径

- **先看 steal。** 跑 `vmstat 1` 看 `st` 列，不为 0 的机器只看 p50。Xian 被定为基准测试机，启用前要先确认它的 steal 为 0；如果和 Osaka 一样，它就不适合测内部延迟。
- **排除 ring 预热期。** 以策略的 shmem 指标达到所有 ring 的总大小为准（8 个 topic 时是 32 MiB）；1.1 实现之后就不需要这一步了。
- **窗口长度一致，其他条件也要一致。** `celestia_report_interval_seconds` 要相同，各窗口的分位数不能合并，只能比较各窗口分位数的中位数和范围；同一个 commit、同样的 topic、同一时段（消息速率会影响尾部）。只比 p50 到 p99.9，max 只用来发现异常，不用来做对比。
- **只跑 release 构建。** release 构建是实测探针：连 Celestia 上报，且拒绝打印行情数据；debug 构建只打印、不上报，它的数字不进对比。所以 host 的 unit 里不再传 `--data-print-interval-seconds`，默认就是不打印。
- **数据在哪。** 延迟报告由 Phanes 写入 `Celestia.latency_reports`：每个窗口每个有样本的 ring 一行，只存各窗口的分位数和窗口的 steal，不存原始消息（[`deploy/clickhouse/schema.sql`](../deploy/clickhouse/schema.sql)）；Grafana 的看板设置和查询在 [`deploy/grafana/README.md`](../deploy/grafana/README.md) 和 [`queries.sql`](../deploy/grafana/queries.sql) 的 Latency 一节。
- **延迟窗口和进程指标用同一个间隔。** 两者都来自 `strategy.toml` 的 `celestia_report_interval_seconds`，`--report-interval-seconds` 已删除；延迟报告窗口头部的 `steal` 是同一个窗口的 `/proc/stat` steal 百分比（和 `top` 的 `%st` 同源），延迟变大时先看它。

## 附：同期发现的 Celestia 断线

北京时间 03:47:39.351–.355，Osaka 和 Tokyo 一共 4 个进程的 Celestia 连接在 4 ms 内同时被重置（`Connection reset without closing handshake`）。问题只能在 Cloudflare Tunnel 或 RedmiBook 一侧，不在交易机器上。同一时段还有：03:15 只有 Osaka 的策略断了；03:19 两台机器都断了，但相隔 3 秒；12:08 只有 Osaka 的行情服务断了，12:27 只有 Tokyo 的行情服务断了。这些断线和延迟无关，记在这里供排查 Phanes 一侧时参考。
