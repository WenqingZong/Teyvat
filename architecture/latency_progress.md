# 延迟优化记录

本文记录开发机上的延迟实测，用来比较每一层优化的实际收益。测试平台固定为下面这台双路开发机，不是 Tokyo/Osaka 的 VPS；不同机器的绝对数字不能直接对比。每次增加一层优化后，在本文追加一个阶段，并保留当时的测试条件、版本和消息速率。服务侧的绑核/忙轮询配置与校验规则见 [`affinity.md`](affinity.md)。当前记录截至 2026-12-30，覆盖阶段 0~3 和文末的当前工作区补充实测（未提交）：

- 阶段 0：完全无优化；
- 阶段 1：绑核 + provider 忙轮询；
- 阶段 2：绑核 + provider 忙轮询 + 内核隔离（`isolcpus` / `nohz_full` / `rcu_nocbs` / `irqaffinity`）；
- 阶段 3：在阶段 2 之上，Binance connector 优先轮询上一次收到帧的 endpoint。
- 2026-12-30 当前工作区补充实测：三 Binance worker 与 analyzer 窗口直方图复用（未提交，见文末）。

## 测试平台

- 机器：开发机 `Black`，不是专用测试机；测试时 DSH、dsh-web、ClickHouse、zed、rust-analyzer 等日常负载仍在运行。
- CPU：2 × Intel Xeon E5-2680 v4 @ 2.40 GHz，每路 14 个物理核，SMT 开、每核 2 个线程，共 28 个物理核 / 56 个逻辑 CPU。
- NUMA：2 个 node。node 0：逻辑 CPU `0-13,28-41`；node 1：逻辑 CPU `14-27,42-55`。每对 SMT 兄弟是 `i` 与 `i+28`。
- 内存：约 15 GiB。
- 系统：Ubuntu 26.04.1 LTS。
- 内核：`7.0.0-48-generic`，`PREEMPT_DYNAMIC`，`CONFIG_HZ=1000`。
- CPU 调频：`schedutil`，CPU 最大频率 3.3 GHz。
- 测试时阶段 2/3 的启动参数（`/proc/cmdline`）：

  ```text
  isolcpus=1-3,29-31 nohz_full=1-3,29-31 rcu_nocbs=1-3,29-31 irqaffinity=0,4-28,32-55
  ```

  隔离的是 node 0 上 1、2、3 三个物理核及其 SMT 兄弟 29、30、31；CPU 0 留在 housekeeping。`irqbalance` 未安装/未运行，`/proc/irq/default_smp_affinity` 为 `ffffff,1ffffff1`，即 `0,4-28,32-55`。
- 网络路径：开发机不能直连交易所，本地测试经本地 relay 和 DNS shim 连接 Binance，并启动本地 debug Phanes 记录结果。因此本文比较的是同一套本地链路上的相对变化，`network` 的绝对数字不适合跨环境比较。

## 测试方法

- 使用 release 构建的 `market_data_provider` 和 `latency_analyzer`。
- 每次运行前清空 `/dev/shm/market_data_provider`；先等待订阅完成并稳定 12 秒，再连续测量 180 秒。
- `latency_analyzer` 每 10 秒输出一个窗口，共 19 个窗口。下表给出各窗口 p50 / p99 的中位数。
- `provider` 延迟 = `wait + decode + parse + queue`，单位 µs。
- `all rings` 是每个窗口内所有 ring 的 p50 / p99 中位数，不是所有样本合并后的分位数；同一窗口只取有样本的 ring。
- 速率是每个窗口内所有 ring 的样本数除以窗口秒数；消息量随实盘活动变化，表中的速率必须和延迟一起看。

## 四个阶段

### 阶段 0：完全无优化

- provider 使用没有 `[affinity]` 的配置，exchange worker 走默认睡眠路径，没有绑核，也没有 busy poll。
- 没有内核隔离参数。
- 基线代码是 `39b08d6`（主线上一版）。
- 测试配置：单 topic `Binance/BTC-USDT-PERP/BBO`；全量订阅使用 `strategy-latency-all-real-10s.toml` 里的全部 topic。

### 阶段 1：绑核 + provider 忙轮询

- provider 的 `Binance-worker` 绑到逻辑 CPU 0，`latency_analyzer` 主线程绑到逻辑 CPU 1，node 0 的 housekeeping 为 `2-13,30-41`。
- exchange worker 在存在期间忙轮询；没有内核隔离。
- 阶段 1 与阶段 2 使用同一套服务代码；阶段 2 另外改了启动参数和热核编号。

### 阶段 2：绑核 + provider 忙轮询 + 内核隔离

- 启动参数见上面的测试平台。
- provider 的 `Binance-worker` 绑到逻辑 CPU 1，`latency_analyzer` 主线程绑到逻辑 CPU 2，逻辑 CPU 3 预留给 `market_data_recorder`；node 0 的 housekeeping 为 `0,4-13,28,32-41`。
- 三个热角色各自独占一个物理核，且对应的 SMT 兄弟也留在隔离集合中；CPU 0 不再作为热核。

### 阶段 3：优先轮询上一次收到帧的 endpoint

- 阶段 2 的配置不变。
- Binance connector 记录上一次收到帧的 endpoint。`next_event` 先对这个 endpoint 做一次不等待的 poll；它没有完整帧时，才回到等待所有 endpoint 的 `select!`。这样一次 burst 中的后续消息不再每条都重新检查另外三条连接。
- 没有改绑核、忙轮询、内核隔离、ring 格式或策略 API；代码改动只在 `crates/market_data_provider/src/exchanges/binance/mod.rs`。

## 结果

### 绝对延迟

单位 µs；数值是 19 个窗口 p50 / p99 的中位数。

| 场景 | 指标 | 阶段 0：完全无优化 | 阶段 1：绑核 + busy | 阶段 2：再加内核隔离 | 阶段 3：优先轮询 |
|---|---|---:|---:|---:|---:|
| 仅 `BTC-USDT-PERP` 的 `BBO` | provider p50 | 187.39 | 58.53 | 54.91 | 52.51 |
|  | provider p99 | 845.82 | 294.40 | 267.26 | 228.48 |
| 全量订阅，`Binance/PERP/BBO` ring | provider p50 | 3291.14 | 1104.89 | 708.61 | 187.52 |
|  | provider p99 | 23543.81 | 13950.98 | 7593.98 | 938.50 |
| 全量订阅，所有 ring | provider p50 | 2574.34 | 847.87 | 605.70 | 209.28 |
|  | provider p99 | 23461.89 | 11354.11 | 5144.57 | 822.27 |

### 相对上一阶段的改善

| 场景 | 指标 | 阶段 1 相对阶段 0 | 阶段 2 相对阶段 1 | 阶段 3 相对阶段 2 |
|---|---:|---:|---:|---:|
| 单 `BBO` | provider p50 | -68.8% | -6.2% | -4.4% |
|  | provider p99 | -65.2% | -9.2% | -14.5% |
| 全量 `Binance/PERP/BBO` | provider p50 | -66.4% | -35.9% | -73.5% |
|  | provider p99 | -40.7% | -45.6% | -87.6% |
| 全量所有 ring | provider p50 | -67.1% | -28.6% | -65.4% |
|  | provider p99 | -51.6% | -54.7% | -84.0% |

到阶段 2 为止，相对完全无优化：

- 单 `BBO`：p50 -70.7%，p99 -68.4%；
- 全量 `Binance/PERP/BBO`：p50 -78.5%，p99 -67.7%；
- 全量所有 ring：p50 -76.5%，p99 -78.1%。

到阶段 3 为止，相对完全无优化：

- 单 `BBO`：p50 -72.0%，p99 -73.0%；
- 全量 `Binance/PERP/BBO`：p50 -94.3%，p99 -96.0%；
- 全量所有 ring：p50 -91.9%，p99 -96.5%。

### 消息速率

| 场景 | 阶段 0 | 阶段 1 | 阶段 2 | 阶段 3 |
|---|---:|---:|---:|---:|
| 单 `BBO` 总样本速率 | 约 529 条/秒 | 约 560 条/秒 | 约 883 条/秒 | 约 372 条/秒 |
| 全量订阅总样本速率 | 约 4071 条/秒 | 约 4250 条/秒 | 约 5793 条/秒 | 约 4703 条/秒 |

阶段 2 的消息速率明显更高（单 topic +58%，全量 +36%），延迟仍然下降；所以阶段 2 的收益不是行情量变少造成的。
阶段 3 的消息速率反而比阶段 2 低（单 topic -58%，全量 -19%），延迟继续下降；所以阶段 3 的收益也不是行情量变多造成的。阶段 3 和阶段 2 不是严格同负载，同一时段的对照见后面。

### 分项变化

`wait` 和 `queue` 的 p50（µs）：

| 场景 | 指标 | 阶段 0 | 阶段 1 | 阶段 2 | 阶段 3 |
|---|---|---:|---:|---:|---:|
| 单 `BBO` | wait | 119.30 | 28.19 | 25.26 | 24.34 |
|  | queue | 63.65 | 28.19 | 25.33 | 26.82 |
| 全量 `Binance/PERP/BBO` | wait | 450.30 | 241.15 | 104.70 | 75.33 |
|  | queue | 1773.57 | 591.87 | 386.81 | 86.08 |

`wait` 是内核时间戳到 `recvmsg` 返回的时间，`queue` 是一次读取返回到开始解码、以及解析完成到写入前的排队。一次 `recvmsg` 可能带回多帧并共享同一组时间戳；成批处理时，后面消息等待前面消息的时间会记入 `queue`，而 worker 处理上一批期间新到达的数据，等它回来读取时会记入 `wait`。所以两个分项都包含串行 backlog，不能分别当作纯内核调度时间和纯 worker 内部排队时间；阶段 2 的调度隔离主要降低前者，阶段 3 主要降低每条消息重新检查其他 endpoint 的额外成本。

### 同一时段的对照（阶段 3 验证）

2026-12-20 凌晨在同一台机器、同一配置下连续运行旧二进制（阶段 2）和新二进制（阶段 3）：

| 对照 | 时长 | 速率 | 全量所有 ring provider p99（µs） | 连接错误 |
|---|---:|---:|---:|---:|
| 阶段 2 二进制 | 60 秒 | 2193 条/秒 | 2992.13 | 0 |
| 阶段 3 二进制 | 60 秒 | 1780 条/秒 | 623.10 | 0 |

两组都没有连接错误；阶段 3 的速率还更低，p99 下降约 4.8 倍。另一个 180 秒的旧二进制对照的速率是 3451 条/秒，all rings p99 为 4296.70 µs，但期间出现 4 次 `FuturesPublic` 重连，只作为旁证，不作为正式阶段 3 对照。

### 调度被打断的次数

`schedstat` 第三个字段是线程被切出/重新调度的次数；两个热线程在 180 秒内的计数：

| 场景 | 线程 | 阶段 1 | 阶段 2 | 阶段 3 |
|---|---|---:|---:|---:|
| 单 `BBO` | provider `Binance-worker` | 1852 | 74 | 148 |
|  | analyzer 主线程 | 861 | 63 | 149 |
| 全量订阅 | provider `Binance-worker` | 1848 | 92 | 124 |
|  | analyzer 主线程 | 1700 | 64 | 175 |

阶段 2 的调度切换次数降低了一个数量级，说明 `isolcpus` / `nohz_full` 确实把热线程从大多数抢占里拿出来了。阶段 1 的忙轮询已经把它自己从休眠唤醒路径里拿出来，阶段 2 进一步把内核噪声拿掉。阶段 3 没有改调度配置，这些计数仍远低于阶段 1，但部分高于阶段 2；这是共享机器上一轮测量的波动，阶段 3 的收益来自应用层轮询，不是调度切换减少。

## 限制和注意事项

- 这是共享开发机上的结果，不是专用裸机；阶段 2 虽然隔离了热核，但内核仍可能接受 SMI、固件中断等不可见干扰，housekeeping 侧也仍有其它工作负载。
- 阶段 0~3 的实际测试时间不同，消息速率不同；阶段 2 的速率比阶段 1 高，阶段 3 的速率比阶段 2 低，因此都不能简单归因于消息量，但也不是严格的同负载 A/B。阶段 3 的 60 秒 A/B 补充了同一时段的直接对照。
- 阶段 1 的热核是 0/1，阶段 2 是 1/2；对比同时包含“内核隔离”和“把热核从 CPU 0 移开”两个变化，无法从这组数据单独拆出 `isolcpus` 的贡献。
- 每个阶段每个场景只测了一轮 180 秒；要验证稳定性需要重复更多轮。表中给的是每个窗口分位数的中位数，不是所有原始样本合并后的总 p50/p99。
- 阶段 2/3 的隔离参数只在这台开发机上验证过。其它裸机复制时必须按本机 NUMA/SMT 拓扑重新选热核和 housekeeping，并运行 `affinity_validator`；VPS 不适用。
- 阶段 3 只改 Binance connector 的轮询顺序；OKX 合成源和测试 fixture 不覆盖这个收益，开发机的本地链路又会放大成批到达，因此绝对数字只用于同一环境内比较。
- 本地 relay 和调试 Phanes 与实际生产网络路径不同，绝对值不能直接和 Tokyo/Osaka 的 VPS 数字比较。

## 附：更早的未绑核 busy 原型（未合入）

在最终分支之前还试过临时的硬编码 busy worker：只让 worker 忙轮询，不绑核、不改内核。这组数据不是正式阶段，但保留下来：

| 场景 | provider p50 | provider p99 | 速率 |
|---|---:|---:|---:|
| 单 `BBO` | 33.34 | 163.58 | 约 430 条/秒 |
| 全量 `Binance/PERP/BBO` ring | 300.54 | 5259.26 | 约 4360 条/秒 |

这组测试的时间、消息速率和代码状态都和上面三个阶段不同，不能直接和正式阶段比较；它只能说明忙轮询本身就有很大收益，不能说明绑核或内核隔离没有价值。后续若要判断绑核的净作用，需要在同一时间段、同一消息率下做“unpinned busy”对照。

## 下一步

当前阶段 3 是阶段 2 加上 Binance connector 的优先 endpoint 轮询。全量订阅所有 ring 的 provider p99 中位数从阶段 2 的 5144.57 µs 降到 822.27 µs，但距离 600 µs 仍有差距；剩余尾部主要是同一 worker 上多个 endpoint/stream 仍串行处理，以及每条消息仍要经过 async `select!`、payload 解析、序列化和 ring 写入。

尚未测试的方向仍在 [`plan/latency.md`](../plan/latency.md)，主要是 ring 大页和现货 trades 帧整帧发布；ring 预分配（`posix_fallocate` + `MAP_POPULATE`）和自研定长槽 ring 已经实现，见 [`market_data_provider.md`](market_data_provider.md)。阶段 3 之后的优先候选是把不同 endpoint/stream group 拆成独立 worker（一连接一 worker，ring 仍单写者），或在单连接内做有界 drain 和批量 ring 写入；这些需要先补设计再实现。每完成一层，用相同的 180 秒方法补一个阶段，并更新上面的表格。

## 当前工作区补充实测（2026-12-30，未提交）

这一节测的是 `92491ac` 之上的未提交工作区改动，不是已提交基线；提交前应把结果并入正式阶段记录。

### 平台与配置

- 阶段 0~3 的 Ubuntu 26.04.1 / 7.0.0-48-generic 记录来自重装前；当前机器是 Debian 13（trixie），内核 `6.12.122+deb13-amd64`，硬件仍是同一台双路 E5-2680 v4（28 物理核 / 56 线程 / 约 15 GiB）。
- 当前启动参数是 `isolcpus=1-4,29-32 nohz_full=1-4,29-32 rcu_nocbs=1-4,29-32 irqaffinity=0,5-28,33-55`；`irqbalance` 未安装、未运行，`/proc/irq/default_smp_affinity` 为 `fffffe,1fffffe1`。
- provider 使用 `Binance = [1, 3, 4]`：三个 worker 分别处理 BBO、成交与盘口、价格与 K 线；`housekeeping = "0,5-13,28,33-41"`，`numa_node = 0`。`latency_analyzer` 的 `poller = 2`，轮询线程也独占一个物理核。三个 provider worker 和 analyzer 都保持 100% 忙轮询，窗口 steal 为 0.0%。
- 链路仍是本地 relay 经 8080 HTTP proxy 连接 Binance；release `market_data_provider` + release `latency_analyzer` + debug Phanes；实盘 SBE；1414 个 topic（`deploy/latency_analyzer/strategy.example.toml`）；10 分钟，60 个 10 秒窗口；消息速率 4278.60 msg/s。

### 结果

单位 µs；all-rings 是每个窗口内各 ring 的中位数，再对 60 个窗口取中位数：

| 指标 | p50 | p99 | p99.9 | max |
|---|---:|---:|---:|---:|
| provider | 30.96 | 123.23 | 160.32 | 162.75 |
| transport | 0.48 | 3.04 | 5.10 | 8.57 |
| internal | 32.79 | 124.25 | 161.08 | 164.35 |

作为同一机器上的上下文：未拆 worker 的旧单 worker 10 分钟运行（3604.85 msg/s）provider p99.9 为 356.48 µs、internal p99.9 为 435.59 µs；两个 worker（4558.25 msg/s）时分别为 201.28 / 203.51 µs；三个 worker 后达到上表。这里的样本速率、时段不同，不是严格的同负载 A/B。

### 这轮改动

- `latency_analyzer`：每 10 秒窗口关闭后，报告任务把已用完的 HDR 直方图清零并归还给轮询线程，下一个窗口复用。此前每个窗口每个 ring 的第一次记录都会在轮询线程上重新分配 8 个约 200 KiB 的直方图，低流量 ring 的第一批消息会把后续消息的 transport 推高；只订阅 mark/index price 的诊断里，transport p99.9 从 1771.51 µs 降到 15.43 µs。
- `market_data_provider`：`[affinity.exchange_workers]` 的交易所值可以是单个 CPU 或最多 3 个 CPU 的列表；router 按 `MarketDataType` 把 topic 分到互斥 worker 组（2 组：BBO / 其余；3 组：BBO / 成交与盘口 / 价格与 K 线），每个 ring 仍只有一个写者。多个 worker 的线程名带上组号（`Binance-w0` 等）。
- 恢复 worker 常驻自旋、删除 `SO_BUSY_POLL` 传递链（已在 `92491ac` 中）是这轮的前提；analyzer 直方图复用和 worker 拆分是本轮未提交的改动。

### 限制

- 上表的 161.08 µs 是 all-rings 口径；单个 ring 仍有超过 200 µs 的 p99.9 尾部：PERP/BBO provider 320.89 µs、internal 321.53 µs；PERP/TRADE provider 225.41 µs、internal 228.03 µs；SPOT/BBO provider 213.25 µs、internal 213.50 µs；PERP/ORDER_BOOK internal 201.15 µs；SPOT/K_LINE transport 531.01 µs、internal 577.50 µs。不能宣称每个 ring 都低于 200 µs。
- 测试仍经本地 relay/loopback 和 8080 代理；它排除了公网延迟，但不是生产直连网卡的路径。结论只适用于这台机器上的本地实测。
- 这是单次 10 分钟运行，时段和消息速率与之前的 main/phase 3 记录不同；要给出稳定的跨版本结论，需要在同一时段重复或做同负载 A/B。
- 这些改动尚未提交到 git；`92491ac` 是提交时的快照。
