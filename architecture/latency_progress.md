# 延迟优化记录

本文记录开发机上的延迟实测，用来比较每一层优化的实际收益。测试平台固定为下面这台双路开发机，不是 Tokyo/Osaka 的 VPS；不同机器的绝对数字不能直接对比。每次增加一层优化后，在本文追加一个阶段，并保留当时的测试条件、版本和消息速率。服务侧的绑核/忙轮询配置与校验规则见 [`affinity.md`](affinity.md)。当前记录截至 2026-12-19，覆盖三轮：

- 阶段 0：完全无优化；
- 阶段 1：绑核 + provider 忙轮询；
- 阶段 2：绑核 + provider 忙轮询 + 内核隔离（`isolcpus` / `nohz_full` / `rcu_nocbs` / `irqaffinity`）。

## 测试平台

- 机器：开发机 `Black`，不是专用测试机；测试时 DSH、dsh-web、ClickHouse、zed、rust-analyzer 等日常负载仍在运行。
- CPU：2 × Intel Xeon E5-2680 v4 @ 2.40 GHz，每路 14 个物理核，SMT 开、每核 2 个线程，共 28 个物理核 / 56 个逻辑 CPU。
- NUMA：2 个 node。node 0：逻辑 CPU `0-13,28-41`；node 1：逻辑 CPU `14-27,42-55`。每对 SMT 兄弟是 `i` 与 `i+28`。
- 内存：约 15 GiB。
- 系统：Ubuntu 26.04.1 LTS。
- 内核：`7.0.0-48-generic`，`PREEMPT_DYNAMIC`，`CONFIG_HZ=1000`。
- CPU 调频：`schedutil`，CPU 最大频率 3.3 GHz。
- 测试时阶段 2 的启动参数（`/proc/cmdline`）：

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

## 三个阶段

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

## 结果

### 绝对延迟

单位 µs；数值是 19 个窗口 p50 / p99 的中位数。

| 场景 | 指标 | 阶段 0：完全无优化 | 阶段 1：绑核 + busy | 阶段 2：再加内核隔离 |
|---|---|---:|---:|---:|
| 仅 `BTC-USDT-PERP` 的 `BBO` | provider p50 | 187.39 | 58.53 | 54.91 |
|  | provider p99 | 845.82 | 294.40 | 267.26 |
| 全量订阅，`Binance/PERP/BBO` ring | provider p50 | 3291.14 | 1104.89 | 708.61 |
|  | provider p99 | 23543.81 | 13950.98 | 7593.98 |
| 全量订阅，所有 ring | provider p50 | 2574.34 | 847.87 | 605.70 |
|  | provider p99 | 23461.89 | 11354.11 | 5144.57 |

### 相对上一阶段的改善

| 场景 | 指标 | 阶段 1 相对阶段 0 | 阶段 2 相对阶段 1 |
|---|---:|---:|---:|
| 单 `BBO` | provider p50 | -68.8% | -6.2% |
|  | provider p99 | -65.2% | -9.2% |
| 全量 `Binance/PERP/BBO` | provider p50 | -66.4% | -35.9% |
|  | provider p99 | -40.7% | -45.6% |
| 全量所有 ring | provider p50 | -67.1% | -28.6% |
|  | provider p99 | -51.6% | -54.7% |

到阶段 2 为止，相对完全无优化：

- 单 `BBO`：p50 -70.7%，p99 -68.4%；
- 全量 `Binance/PERP/BBO`：p50 -78.5%，p99 -67.7%；
- 全量所有 ring：p50 -76.5%，p99 -78.1%。

### 消息速率

| 场景 | 阶段 0 | 阶段 1 | 阶段 2 |
|---|---:|---:|---:|
| 单 `BBO` 总样本速率 | 约 529 条/秒 | 约 560 条/秒 | 约 883 条/秒 |
| 全量订阅总样本速率 | 约 4071 条/秒 | 约 4250 条/秒 | 约 5793 条/秒 |

阶段 2 的消息速率明显更高（单 topic +58%，全量 +36%），延迟仍然下降；所以阶段 2 的收益不是行情量变少造成的。

### 分项变化

`wait` 和 `queue` 的 p50（µs）：

| 场景 | 指标 | 阶段 0 | 阶段 1 | 阶段 2 |
|---|---|---:|---:|---:|
| 单 `BBO` | wait | 119.30 | 28.19 | 25.26 |
|  | queue | 63.65 | 28.19 | 25.33 |
| 全量 `Binance/PERP/BBO` | wait | 450.30 | 241.15 | 104.70 |
|  | queue | 1773.57 | 591.87 | 386.81 |

`wait` 是内核收到数据后等待 worker 调度/拷贝的时间，`queue` 是消息在 worker 内部排队的时间；这两个分项同时下降，和忙轮询及内核隔离的目标一致。

### 调度被打断的次数

`schedstat` 第三个字段是线程被切出/重新调度的次数；两个热线程在 180 秒内的计数：

| 场景 | 线程 | 阶段 1 | 阶段 2 |
|---|---|---:|---:|
| 单 `BBO` | provider `Binance-worker` | 1852 | 74 |
|  | analyzer 主线程 | 861 | 63 |
| 全量订阅 | provider `Binance-worker` | 1848 | 92 |
|  | analyzer 主线程 | 1700 | 64 |

阶段 2 的调度切换次数降低了一个数量级，说明 `isolcpus` / `nohz_full` 确实把热线程从大多数抢占里拿出来了。阶段 1 的忙轮询已经把它自己从休眠唤醒路径里拿出来，阶段 2 进一步把内核噪声拿掉。

## 限制和注意事项

- 这是共享开发机上的结果，不是专用裸机；阶段 2 虽然隔离了热核，但内核仍可能接受 SMI、固件中断等不可见干扰，housekeeping 侧也仍有其它工作负载。
- 阶段 0、1、2 的实际测试时间不同，消息速率不同；阶段 2 的速率更高，因此延迟下降不能简单归因于消息量减少，但也不是严格的同负载 A/B。
- 阶段 1 的热核是 0/1，阶段 2 是 1/2；对比同时包含“内核隔离”和“把热核从 CPU 0 移开”两个变化，无法从这组数据单独拆出 `isolcpus` 的贡献。
- 每个阶段每个场景只测了一轮 180 秒；要验证稳定性需要重复更多轮。表中给的是每个窗口分位数的中位数，不是所有原始样本合并后的总 p50/p99。
- 阶段 2 的隔离参数只在这台开发机上验证过。其它裸机复制时必须按本机 NUMA/SMT 拓扑重新选热核和 housekeeping，并运行 `affinity_validator`；VPS 不适用。
- 本地 relay 和调试 Phanes 与实际生产网络路径不同，绝对值不能直接和 Tokyo/Osaka 的 VPS 数字比较。

## 附：更早的未绑核 busy 原型（未合入）

在最终分支之前还试过临时的硬编码 busy worker：只让 worker 忙轮询，不绑核、不改内核。这组数据不是正式阶段，但保留下来：

| 场景 | provider p50 | provider p99 | 速率 |
|---|---:|---:|---:|
| 单 `BBO` | 33.34 | 163.58 | 约 430 条/秒 |
| 全量 `Binance/PERP/BBO` ring | 300.54 | 5259.26 | 约 4360 条/秒 |

这组测试的时间、消息速率和代码状态都和上面三个阶段不同，不能直接和正式阶段比较；它只能说明忙轮询本身就有很大收益，不能说明绑核或内核隔离没有价值。后续若要判断绑核的净作用，需要在同一时间段、同一消息率下做“unpinned busy”对照。

## 下一步

当前阶段 2 已经是“服务代码绑核+忙轮询”和“开发机内核隔离”的组合结果。尚未测试的方向仍在 [`plan/latency.md`](../plan/latency.md)，主要是 ring 预映射、现货 trades 帧整帧发布和更远的自研定长槽 ring。每完成一层，用相同的 180 秒方法补一个阶段，并更新上面的表格。
