# 延迟基准 latency_baseline

`latency_baseline` 是一个独立的行情延迟下限探针，用来判断行情服务这套架构相对于“直接连接交易所 websocket”多花了多少时间。它只连接 Binance USDⓈ-M 的 BTCUSDT 永续 `bookTicker`，收到 BBO 后按 provider 的同一套时间戳口径输出 `provider / wait / decode / parse / queue`。

- **只依赖交易所和标准库/通用库**：不经过 Phanes、API key、`market_data_provider`、共享内存 ring、策略进程或 transport 层。它不是生产服务，不会部署；需要 bench 时在能直连 Binance 的机器上运行。开发机不能直连时，需要提供可达 Binance 的网络，或像本地 provider 测试那样经 relay/proxy 转发。
- **硬编码**：地址是 `wss://fstream.binance.com/public/stream`，连接后发送一条订阅 `btcusdt@bookTicker` 的消息；读取使用 JSON，解析使用 `serde_json` 封装成 `BookTicker`。改到其它 stream 需要改文件顶部的 URL、host、port 和 SUBSCRIBE 常量。
- **时间戳口径**：TCP 读取用 `SO_TIMESTAMPING` 的软件接收时间戳，以及 `recvmsg` 返回到用户态的时间；`decode_start` 是本次 WebSocket receive 调用开始与用户态接收时间中较晚者；`parsed` 是 `serde_json` 解析成 `BookTicker` 之后。和 provider 一样，控制帧处理排在数据前面的时间归 `queue`。
- **与 provider 的边界差异**：基准在 `parsed` 就结束，没有序列化、ring 写入、pending 发布队列、strategy 或 transport。因此它的 `provider` 等于 `wait + decode + parse + queue`，其中 `queue` 只含同一次读取/调用内的队头等待，不含解析后的发布排队；它的 `parse` 是普通 `serde_json` 解析，不是 provider 的手写扫描器或 SBE 解码。它只订阅一个 stream，负载也远小于 provider 的多 endpoint 配置。
- **输出**：每 10 秒输出一行，五个阶段都是 `p50/p90/p99/p99.9/max`，单位 µs；样本数写在行首。连接断开后 1 秒重连。常量都在 [`src/bin/latency_baseline.rs`](../src/bin/latency_baseline.rs) 顶部，便于临时调整窗口和 stream。

代码在 [`src/bin/latency_baseline.rs`](../src/bin/latency_baseline.rs)，运行：

```bash
cargo run --release --bin latency_baseline
```
