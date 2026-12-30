# 行情服务计划

状态：以下各项均未实现；K 线的 provider 侧已实现，只剩策略侧 buffer，见 [`kline.md`](kline.md)。其余尚未展开，动手前需要先讨论。已实现部分见 [`architecture/market_data_provider.md`](../architecture/market_data_provider.md)。

## 功能

- **Coindesk mapped / unmapped 检查**：具体内容待讨论。
- **跨重启保留订阅集合**：目前行情服务重启后靠策略每 10 秒一次的 `/resubscribe` 恢复订阅；以后由行情服务自己持久化。
- **OKX connector**：`OkxConnector` 目前是 dummy，每 10 ms 发合成数据；换成真实实现后删除 `exchanges/synthetic.rs`。

## 代码里的 TODO

| 位置（`crates/market_data_provider/` 下） | 内容 |
|---|---|
| `src/time.rs` | 给毫秒、微秒、纳秒各自独立的时间戳类型，让类型系统拒绝混用单位；在此之前，裸整数时间戳在名字里带单位 |
| `src/exchanges/worker.rs` | 现在每个交易所一个 worker 线程；Tokyo 已是 6 核机器，可考虑按（交易所，行情类型）拆分 worker，便于给每个 worker 绑独立核（配合 [`latency.md`](latency.md)「绑核」） |
| `src/exchanges/mod.rs` | `ExchangeConnector::next_event` 的接口形状是临时的，需要详细讨论 |

另有一个已知优化，不在上表（代码在 layline）：`layline/src/types/market_data.rs` 的 `OrderBook` 变体让 `MarketData` 明显大于 BBO/trade 的 move。当前按“先正确、后优化”保留内联、不加堆分配；以后用 latency bench 决定是否装箱或拆分传输。
