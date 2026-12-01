# K 线订阅与历史回填

状态：设计已定，暂不实现。前置的交易所 REST rate limiter 已实现，K 线的请求加到 `exchanges/binance/endpoint.rs` 的权重表即可。

## 范围

- 只做 **5m** K 线，不做 1m、日线等其他周期。
- 策略的 K 线 topic **只在启动时一次性订阅**，运行中不动态追加 K 线 instrument。
- 只做已完成的 K 线：`x=false` 的当前 K 线忽略；REST 返回的当前未完成 K 线也丢弃。
- 不发布未完成 K 线，不缓存最新值；MDP 收到什么就发布什么，去重和指标计算由策略负责。

## 类型

新增 `MarketDataType::Kline`：

- serde/ring 拼写：`KLINE`
- ring 路径：`{root}/{strategy}/{exchange}/{SPOT|PERP}/KLINE.dat`

新增 `Kline`：

- `instrument`
- `exchange_time_nanoseconds`：实时 K 线取交易所事件时间 `E`；历史 K 线为 `None`
- `latency_metric`
- `open_time_nanoseconds`
- `close_time_nanoseconds`
- `open_price`
- `high_price`
- `low_price`
- `close_price`
- `base_volume`
- `quote_volume`

不带：

- interval：这个类型按约定就是 5m。
- `is_closed`：能到策略手里的必然是已完成的。
- sequence：去重键是 `open_time`。
- trade count、taker buy volume：当前不需要。

`MarketData` 新增 `Kline(Kline)`；策略 trait 新增 `on_kline`。OKX 仍由 `SyntheticFeed` 生成 dummy K 线。

## 时间范围：左闭右开，整数纳秒

- `open_time_nanoseconds`：对齐到最近的 5 分钟边界。
  - 用“最近”而不是向下取整：交易所时间戳偶尔会早几百毫秒，向下取整会把它算到上一个 5 分钟。
- `close_time_nanoseconds = open_time_nanoseconds + 300_000_000_000`。
- 区间是 `[open, close)`，结束时间正好在 5 分钟边界上。
- 不保存 Binance 的 `T`（`T = open + 299_999_999_999` 纳秒）；`T` 只用于判断 REST 返回的那条是否已完成。
- `exchange_time_nanoseconds` 不参与 rounding：实时用 `E`，历史为 `None`。

## Binance REST

| 市场 | live | demo | 单次上限 |
|---|---|---|---|
| 现货 | `https://api.binance.com/api/v3/klines` | `https://demo-api.binance.com/api/v3/klines` | 1000 |
| 永续 | `https://fapi.binance.com/fapi/v1/klines` | `https://demo-fapi.binance.com/fapi/v1/klines` | 1500 |

- 参数：`symbol`、`interval=5m`、`limit=<上限>`。
- `symbol` 用现有的 `venue_symbol`：现货股票是 `AAPLBUSDT`，永续是 `AAPLUSDT`。
- “有多深回填多深”指**一次请求取满**，不分页、不回溯到上市第一天。
- 返回数组包含当前未完成 K 线，按原始 `close_time < now` 过滤掉。
- 历史 K 线的 `exchange_time_nanoseconds = None`；`latency_metric.provider_receive_time_nanoseconds` 在解析 REST 响应时设置，写 ring 时再覆盖 write time。

## 订阅流程

策略启动只发 `/subscribe`；不需要先 `/unsubscribe`。

1. 策略调用 `/subscribe`，带上启动时的完整 topic 集合。
2. HTTP handler 对请求里的 K 线 topic 先拉 REST 历史。
   - 历史拉取在 HTTP handler / 后台任务里，不在交易所 worker 的热循环里；否则 rate limiter 的 sleep 会停住所有策略的实时数据。
   - 任何一个 instrument 拉取失败，就在任何状态改变之前返回 503，让策略重试。
3. 历史准备好后，coordinator 安装 topic；worker 对新增的 K 线 topic：
   - 重置该策略的 K 线 ring；
   - 按 `open_time` 升序写入历史；
   - 标记 live，开始写实时 K 线。
4. `/subscribe` 返回 ring 路径；策略打开 `MarketDataReader`。
5. K 线 reader 从 ring 位置 0 开始读，所以历史在 reader 打开之前或之后写入都能读到。

### `/subscribe` 与 `/resubscribe`

- `/subscribe` 对 K 线**永远触发回填**，即使 provider 还持有该策略的旧 topic（崩溃重启的 30 秒租约内）。
  - 这是“策略重启”和“策略 2 新加入”的统一逻辑。
  - 不需要 `/unsubscribe`，也不需要 `new_session` 标志。
- `/resubscribe` 只续租：不拉历史、不重置 ring。
- 因为 K 线 topic 只在启动时订阅，运行中不会出现“重置 ring 破坏已有 K 线 instrument”的情况。
  - 运行中如果只新增非 K 线 topic，请求里不要带已有的 K 线 topic；否则 `/subscribe` 会把它们当成重新订阅，触发回填和 ring 重置。

### 为什么 K 线 reader 从 0 开始

`MarketDataReader` 现在从当前生产者位置开始读。如果历史在 `/subscribe` 处理期间写入、reader 在响应之后才打开，历史会被全部跳过。  
K 线 ring 在写历史前重置到 0，reader 对 `KLINE` ring 使用 `with_initial_position(0)`，从 0 开始读，这个问题就不存在。

其他类型的 ring 仍然从当前位置开始读，行为不变。

### ring 归属

- 每个策略有自己的 ring。
- 历史只写**新订阅策略自己的** K 线 ring，不广播给其他策略；已有策略完全不受影响。

## 策略侧

每个 instrument 一个 buffer（例如 `VecDeque<Kline>`），长度固定为 `K_LINE_HISTORY_LENGTH`；不同 instrument 不能混在一个 Vec 里。

`on_new_k_line` 的逻辑：

```text
if len(buffer) < K_LINE_HISTORY_LENGTH:
    insertion_sort_insert(new)      # 按 start 排序；同一 start 只保留一条
else:
    if new.start == buffer[-1].end:
        buffer.append(new)
        buffer.popleft()
    else if buffer.contains_start(new.start):
        # 重复的旧 K 线，忽略
    else:
        # 缺口或无法解释的乱序：清空该 instrument 的 buffer，用之后的实时 K 线重新攒
        buffer.clear()
        buffer.append(new)
```

细节：

- `end` 是左闭右开的 `open + 5m`，所以“下一条”满足 `new.start == last.end`。
- `contains` 必须按 `start` 比较，不能比较整个 `Kline`：历史与实时的 `latency_metric`、`exchange_time_nanoseconds` 不同。
- `insertion_sort_insert` 必须按 `start` 去重，否则历史最后一条和实时第一条重复时会插入两条。
- buffer 满了以后不再做完整插入；遇到缺口按上面的“清空重建”处理。
- 只有攒够 `K_LINE_HISTORY_LENGTH` 条且连续时才允许交易。

## 前置：交易所 REST rate limiter

已实现，见 [`architecture/overview.md`](../architecture/overview.md) 的 `rate_limit` 和 `rest`。

- K 线回填对每个 K 线 instrument 发一次 REST 请求，全部走 `layline::rest::Client` 的 host 预算。
- 加 `RestEndpoint` 到 `exchanges/binance/endpoint.rs`（host、权重、URL）；实测权重：现货 `klines` limit=1000 是 2，合约 limit=1500 是 10、1000 是 5、500 是 2。
- REST 拉取放在 `/subscribe` 的 handler 里，不在交易所 worker 的 connector 循环里：worker 的 runtime 是 current_thread，`await` 本身不会停住 WS 循环，但回填是 n 个串行请求，属于请求路径，失败要能直接回 503。

## 测试

- `message`/REST 解析：5m、OHLCV、当前未完成 K 线过滤、`T` 不参与存储。
- 时间：`open` 对齐 5m；`close = open + 5m`；整数纳秒；左闭右开。
- `/subscribe` 触发历史回填；`/resubscribe` 不触发；provider 仍持有 topic 时重启也能回填。
- K 线 reader 从 0 开始读；历史在 reader 打开前后写入都能读到。
- 历史只写新策略自己的 ring，已有策略不受影响。
- 策略 buffer：未满时插入排序、按 start 去重、满了以后追加/重复/缺口清空重建。
- OKX dummy 能产生 5m K 线。
