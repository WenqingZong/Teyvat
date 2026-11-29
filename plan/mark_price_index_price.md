# Mark price 与 index price（暂缓）

状态：设计已定，暂不实现。先做交易所 REST 的 rate limiter 和 K 线订阅/历史回填；本页保留结论，避免以后重新讨论。

## 数据含义

- **mark price**：交易所用于保证金和强平的标记价格，只有衍生品有。
- **index price**：现货指数价格，用来计算 mark price。它不是某个现货成交价。
- **现货没有 mark price**。Binance 现货 JSON 流和 SBE 流都没有 mark/index，只有 `@referencePrice`（给 `BAZUSD` 这类符号的参考价），不是指数。

## Binance 提供的流

- 永续 `@markPrice@1s` 一条事件同时带：
  - `p`：mark price
  - `i`：index price
  - `E`：事件时间
  - `T`：**下一次资金费时间**，不是行情时间
- 因此解析时必须用 `E`，不能复用现有 `EventData` 里把 `T` 当 transaction time 的字段。
- 现货没有对应的流。现货的 index price 从**同标的的 U 本位永续** `@markPrice@1s` 里取 `i`，instrument 仍然是现货。
  - `BTC-USDT-SPOT` 用 `btcusdt@markPrice@1s`。
  - 股票现货的 symbol 是 `AAPLBUSDT`，但它对应的永续是 `AAPLUSDT`；现货 index 必须用永续拼写，不能用 `venue_symbol(spot)` 直接拼。

## 订阅规则

- `Spot` 只能订阅 `IndexPrice`，不能订阅 `MarkPrice`。
- `Perpetual` 可以订阅 `IndexPrice` 和 `MarkPrice`。
- `Spot + MarkPrice` 是**策略配置错误**：
  - 在策略配置加载时拒绝，错误在策略启动时立即出现。
  - 不放进 layline，也不让 MDP 再校验一遍；MDP 默认收到的 topic 是合法的。
  - MDP 的 Binance `venue_stream::route` 对这个组合没有对应流，实现时用不可达断言表达“配置已保证不会出现”，而不是再加一层校验。

## 类型

新增 `MarketDataType`：

- `MarkPrice` → `MARK_PRICE`
- `IndexPrice` → `INDEX_PRICE`

新增 `Price`：

- `instrument`
- `exchange_time_nanoseconds`：交易所事件时间，来自 `E`
- `latency_metric`
- `price`

`MarketData` 新增：

- `MarkPrice(Price)`
- `IndexPrice(Price)`

`Price` 没有 sequence：Binance 的 markPrice 事件不提供序号。策略按 `exchange_time_nanoseconds` 或自己的时间窗口处理。

策略回调：

- `on_mark_price`
- `on_index_price`

ring 路径：

- `{root}/{strategy}/Binance/PERP/MARK_PRICE.dat`
- `{root}/{strategy}/Binance/PERP/INDEX_PRICE.dat`
- `{root}/{strategy}/Binance/SPOT/INDEX_PRICE.dat`

## 连接与路由

一个 `@markPrice@1s` 事件可以同时喂多个 topic：同一 underlying 的现货 index、永续 index、永续 mark 都映射到同一个 stream。

| Topic | Endpoint | Stream |
|---|---|---|
| `SPOT/INDEX_PRICE` | `FuturesMarket` | `<perp_symbol>@markPrice@1s` |
| `PERP/INDEX_PRICE` | `FuturesMarket` | `<symbol>@markPrice@1s` |
| `PERP/MARK_PRICE` | `FuturesMarket` | `<symbol>@markPrice@1s` |

`json_topics` 会返回这个 stream 上所有被订阅的 topic；每个 topic 按自己的 `market_data_type` 取 `p` 或 `i`。

更新频率用 `@markPrice@1s`（每秒），不用默认的 3 秒。

## OKX

`OkxConnector` 仍然全部返回 dummy 数据，三种新类型都由 `SyntheticFeed` 生成固定值。

## 测试

- `venue_stream`：现货 index 用永续 symbol；股票 `AAPLBUSDT` → `AAPLUSDT`。
- `message`：`p`/`i` 解析；`E` 不被 `T` 覆盖。
- 策略配置：`Spot + MarkPrice` 启动失败。
- ring：`MARK_PRICE`/`INDEX_PRICE` 元数据与 rkyv 往返。
- OKX dummy：三种新类型都能收到。
