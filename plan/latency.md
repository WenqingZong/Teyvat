# 延迟计划

状态：绑核、忙轮询和内核隔离机制已经实现，见 [`architecture/affinity.md`](../architecture/affinity.md)；其余提速方向未实现，动手前需要先讨论，标 **【待定】** 的条目需要先确认。所有优化都应在目标机器上重新实测后再决定是否保留。测量方式见 [`architecture/latency_analyzer.md`](../architecture/latency_analyzer.md)；口径：**provider** = 行情服务从内核收到数据到序列化之前，分解为 provider_wait / provider_decode / provider_parse / provider_queue；**transport** = 序列化、写进 ring 到策略读到；**strategy_parse** = 策略读到到开始记录延迟；internal = provider + transport + strategy_parse（详见 [`architecture/market_data_provider.md`](../architecture/market_data_provider.md)「时间戳」）。

## 1. 提速方向（按预期收益和代价排序，每项先在目标机器上实测再决定是否保留）

### 1.1 ring 放到大页【待定】

ring 预分配（`posix_fallocate` + `MAP_POPULATE`）已经实现，见 [`architecture/market_data_provider.md`](../architecture/market_data_provider.md)「传输」。剩下的是把 ring 放到大页上；需要改系统配置，收益要在目标机器上实测。8 MiB 的 ring 目前只占少量大页，主要收益是减少 TLB miss。

### 1.2 生产裸机上的内核隔离【待定】

- **已实现：** provider 的每个交易所 worker 可绑定到独立逻辑 CPU 并忙轮询，策略/recorder 的 ring poller 和交易策略的 execution 线程可绑定到自己的逻辑 CPU，其他线程由每个服务的 `[affinity]` 收到同一个 NUMA node 的 `housekeeping` 集合；`affinity_validator` 检查跨服务的 node、SMT 兄弟和热核冲突。
- **VPS 结论：** 宿主/KVM 调度造成的长尾不是 guest 内忙轮询能解决的，VPS 上只保留默认的睡眠 worker。
- **待做：** 把同样的内核启动参数（热 CPU 及其 SMT 兄弟的 `isolcpus`、`nohz_full`、`rcu_nocbs`，以及 IRQ affinity）部署到生产裸机。每台机器需要按自己的 CPU 拓扑重新选择热核和 housekeeping，并运行 `affinity_validator`。**验证：** 在目标裸机上对比绑核+忙轮询加不加隔离的 p99.9、per-thread 非自愿上下文切换和 `max`。这一层不在服务 TOML 里。

### 1.3 现货 trades 帧整帧发布【待定】

- **第一步只测量：** 先统计 SBE trades 帧每帧有多少笔成交，以及每笔从出 `pending` 到写完 ring 的耗时。**做法：** 如果一笔一笔处理确实是尾部变长的原因，就降低每笔的成本，例如同一帧的成交在一次循环里连续发布，不再每笔都回到 `select!`；具体形状和 `ExchangeConnector::next_event` 的接口一起讨论（见 [`market_data_provider.md`](market_data_provider.md)「待讨论的设计与优化」）。**预期：** 现货 Trade 的 provider p99 降到其他 topic 的水平。

> **背景（代码事实）：** SBE 的一个 trades 帧带多笔成交，它们共享同一帧的 kernel_receive、user_space_receive、decode_start 和 tls_decoded 时间，之后逐笔进入 `pending`，各自的 parsed 和 write 时间不同，所以帧里越靠后的成交等得越久，这是真实延迟而不是测量误差。每帧有多少笔成交、每笔的处理成本是多少，都还没测。

## 2. 以后做对比时的口径

- **先看 steal。** 跑 `vmstat 1` 看 `st` 列，不为 0 的机器只看 p50；基准测试机启用前要先确认它的 steal 为 0。
- **排除 ring 预热期。** 以策略的 shmem 指标达到所有 ring 的总大小为准；1.1 实现之后就不需要这一步了。
- **窗口长度一致，其他条件也要一致。** `celestia_report_interval_seconds` 要相同，各窗口的分位数不能合并，只能比较各窗口分位数的中位数和范围；同一个 commit、同样的 topic、同一时段（消息速率会影响尾部）。只比 p50 到 p99.9，max 只用来发现异常，不用来做对比。
- **只跑 release 构建。** release 构建是实测探针：连 Celestia 上报，且拒绝打印行情数据；debug 构建只打印本地延迟报告、不上报延迟样本（进程监控仍上报），它的数字不进对比。所以 host 的 unit 里不要再传 `--data-print-interval-seconds`，默认就是不打印。
- **数据在哪。** 延迟报告由 Phanes 写入 `Celestia.latency_reports`：每个窗口每个有样本的 ring 一行，只存各窗口的分位数和窗口的 steal，不存原始消息（[`deploy/clickhouse/schema.sql`](../deploy/clickhouse/schema.sql)）；Grafana 的看板设置和查询在 [`deploy/grafana/README.md`](../deploy/grafana/README.md) 和 [`queries.sql`](../deploy/grafana/queries.sql) 的 Latency reports 一节。
- **延迟窗口和进程指标用同一个间隔。** 两者都来自 `strategy.toml` 的 `celestia_report_interval_seconds`，`--report-interval-seconds` 已删除；延迟报告窗口头部的 `steal` 是同一个窗口的 `/proc/stat` steal 百分比（和 `top` 的 `%st` 同源），延迟变大时先看它。
