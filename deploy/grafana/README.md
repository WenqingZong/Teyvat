# Grafana（RedmiBook）

Grafana 运行在 RedmiBook 的 `127.0.0.1:3000`，由 systemd 的 `grafana-server` 管理。

已配置为**无需登录的只读访问**：打开看板不需要登录，也不能修改。数据源和看板都在 Grafana 里手动维护；仓库不保存部署脚本、数据源或看板文件。

## Latency 看板

延迟数据在 `Celestia.latency_reports`（建表和 Phanes 入库见 [`architecture/phanes.md`](../../architecture/phanes.md)）；面板 SQL 在 [`queries.sql`](queries.sql) 的 `Latency reports` 一节。看板仍在 Grafana 里手动建，建议新建一个名为 **Latency** 的看板：它的变量和时间范围与进程看板分开，也不用给进程看板加 `ring`/`percentile` 两个用不到的变量。

### 变量

`server`、`process`、`ring` 都是 Query 类型、**单选**（不勾选 Multi-value / Include All）：

| 变量 | 查询 |
|---|---|
| `server` | `SELECT DISTINCT server FROM Celestia.latency_reports FINAL ORDER BY server` |
| `process` | `SELECT DISTINCT process FROM Celestia.latency_reports FINAL ORDER BY process` |
| `ring` | `SELECT DISTINCT concat(exchange, '/', underlying_type, '/', market_data_type) AS ring FROM Celestia.latency_reports FINAL ORDER BY ring` |

`ring` 是报告聚合的单位（交易所 + SPOT/PERP + 行情类型，不是单个 instrument），形如 `Binance/PERP/BBO`。比例柱状图只对单个 server/process/ring 有意义：多选会把不同 ring 的柱子叠在一起，所以这三个变量都用单选。

`percentile` 是 Custom 类型、**单选**，选项 `p90`、`p99`、`p99.9`、`max`，默认建议 `p99`。它只控制第二张**合并图**的分位数；第一张固定显示 p50。commit 不再是看板变量，也不作为图线标签：图线跨 commit 连续显示，不按版本分组。

如果查询报 `Tuple doesn't have element with index '0'`，说明 `${percentile}` 没有被替换（其他变量会被替换），而这个字面量让 `indexOf` 返回 0。检查看板里是否有名为 `percentile` 的变量、名字是否完全一致、是否已经选中了一个值；在 Explore 里直接运行这两条 selected 查询也会因为没有 dashboard 变量而报同样的错。

### 行 1：Internal latency（两张合并图）

**Latency p50** 和 **Latency（p90/p99/p99.9/max）** 两张 Time series 面板，结构相同。每张面板放两个查询：

- `Latency p50 lines` / `Latency selected percentile lines`：provider、provider_wait、provider_decode、provider_parse、provider_queue、transport、internal、strategy_parse 八条折线，单位 µs。provider 是 provider_wait + provider_decode + provider_parse + provider_queue；internal 是 provider + transport + strategy_parse。
- `Latency p50 shares` / `Latency selected percentile shares`：provider_wait、provider_decode、provider_parse、provider_queue、transport、strategy_parse 六个百分比系列，单位 percent。每个窗口它们堆叠成一根柱子，显示六个分量的相对占比。

`lines` 查询的数值列是 `microseconds`，`shares` 查询的数值列是 `percent`；两者是面板里 A/B 两个独立的查询，不要互相替代。

每张面板的配置：

- 面板类型 **Time series**；两个查询的 Query type 都选 **Time series**，lines 查询放 A，shares 查询放 B。
- 面板默认 Standard options → Unit 设为 µs（给四条折线用）。
- Overrides → Add field override → **Fields returned by query** → 选 B（shares），加这些 override property：
  - Graph styles → **Draw style** = **Bars**
  - Graph styles → **Stack series** = **Normal**，堆叠分组名填 `shares`（这样只有 B 的三个系列互相堆叠，A 的折线不参与堆叠）
  - Standard options → **Unit** = **Percent (0–100)**
  - Axis → **Placement** = **Right**，Min = `0`，Max = `100`
- lines 查询的四个系列保持 Lines、左 Y 轴、µs（可在 A 上也加 Unit=µs、Placement=Left 的 override 固定）。
- Legend 建议 `{{server}} {{ring}} {{metric}}`；`metric` 对折线是这八个度量名，对柱子是六个分量名加 ` share`。

每个窗口的数据点都有一根柱子，不另外选择时刻。柱子把所选分位数的六个分量按它们的和归一化到 100%。分位数不能相加，所以六段之和不必等于同一窗口 internal 的同一分位数；柱子只用来看各分量的相对占比，不要拿它和 internal 折线严格对账。

### 行 2：Network 和其他面板

- **Network**（BBO，可选）：`Latency network percentiles` 查询，只有 BBO 的 ring 有数据。可以做成一张 Time series，p50..max 五条线，单位 µs，建议 Y 轴对数刻度。
- **Samples per window**（Time series）：所选 ring 每个窗口的消息数，用来看分位数对应的速率。
- **CPU steal**（Time series，单位 percent，0–100）：每个窗口宿主机的 `%st`（和 `top` 同源，见 [`architecture/latency_analyzer.md`](../../architecture/latency_analyzer.md)）。Osaka 常年 27–46% 是免费实例的宿主机调度；延迟高时先看它，再判断是不是代码。
- **Network negative samples**（Time series，可选的诊断面板）：BBO 窗口里 `kernel_receive_wall_time_nanoseconds - exchange_time` 为负的样本数，通常全是 0；负样本不进入 network 直方图，但同窗口的正样本分位数仍会保留，只有没有正样本时该窗口的 network 才为 `NULL`。

数据量很小：一个策略每个报告窗口每个 ring 一行，所以看板直接查 `FINAL` 去重即可。Grafana 的 ClickHouse 插件把非时间、非数值列当标签，所以每个查询只返回一个数值列（`microseconds`/`percent`/`sample_count`/`steal_percent`/`negative_network_sample_count`）和若干标签列。
