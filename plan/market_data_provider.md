# 行情服务计划

状态：以下各项均未实现；已实现部分见 [`architecture/market_data_provider.md`](../architecture/market_data_provider.md)。worker 线程按 `MarketDataType` 拆分、`exchange_workers` 多 worker 组已经实现，不再属于计划。

## 功能

- **Coindesk mapped / unmapped 检查**：具体内容待讨论。
- **跨重启保留订阅集合**：目前行情服务重启后靠策略每 10 秒一次的 `/resubscribe` 恢复订阅；以后由行情服务自己持久化。
- **OKX connector**：`OkxConnector` 目前是占位实现，每 10 ms 发合成数据；换成真实实现后删除 `exchanges/synthetic.rs`。

## 待讨论的设计与优化

- `crates/layline/src/time.rs`：给毫秒、微秒、纳秒各自独立的时间戳类型，让类型系统拒绝混用单位；在此之前，裸整数时间戳在名字里带单位。
- `crates/market_data_provider/src/exchanges/mod.rs`：`ExchangeConnector::next_event` 的接口形状是临时的（同时还有 `try_next_event`），需要详细讨论。
- `crates/layline/src/types/market_data.rs`：`OrderBook` 变体让 `MarketData` 明显大于 BBO/trade 的 move。当前按“先正确、后优化”保留内联、不加堆分配；以后用 latency bench 决定是否装箱或拆分传输。

## 代码里的 TODO / FIXME

- `crates/market_data_provider/src/exit_reason.rs`：`FatalError` 应只表示配置错误，服务器停止时的错误应归入 `UnexpectedPanic`，后者保持最后一个变体。
- `crates/market_data_provider/src/exchanges/binance/mod.rs`：影子对账在没有 WS diff 时会静默跳过一次漂移；对账期间的 depth gap 重同步请求会被丢弃，书本可能长时间未同步。
