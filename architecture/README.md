# 架构文档

本目录描述**已经实现**的系统，给 AI 读：改动某个组件之前，先读它的文档；改完之后，在同一处更新。尚未实现的设计在 [`plan/`](../plan/README.md)，实现后把描述移到这里并从 plan 删除。面向人的系统全貌在 [`README.md`](../README.md)，部署步骤在 [`deploy/README.md`](../deploy/README.md)。

| 文档 | 内容 |
|---|---|
| [`overview.md`](overview.md) | 入口：机器、代码结构、layline 的模块、公共约定、进程监控、线程模型 |
| [`phanes.md`](phanes.md) | 总控：Gnosis（API Key 发放）、Celestia（进程监控）、IP 白名单、推送 |
| [`market_data_provider.md`](market_data_provider.md) | 行情服务：交易所连接、订阅协调、共享内存传输、基准测试 |
| [`order.md`](order.md) | 订单状态机：`Order`、预检查拒绝、交易所回报、在途请求管理 |
| [`affinity.md`](affinity.md) | CPU 亲和性、忙轮询、NUMA 放置和 `affinity_validator` |
| [`latency_analyzer.md`](latency_analyzer.md) | 占位策略和延迟测试 |
| [`latency_baseline.md`](latency_baseline.md) | 独立直连 Binance 的 BTC BBO 延迟基准，用来对比 provider 的额外开销 |
| [`latency_progress.md`](latency_progress.md) | 开发机上的延迟优化记录：测试平台、三阶段结果、限制和下一步 |
| [`market_data_recorder.md`](market_data_recorder.md) | 行情采集器：K 线和收盘后 10 秒的 orderbook 写 ClickHouse |
| [`strategy_framework.md`](strategy_framework.md) | 策略执行脚手架：主线程、后台订阅、共享 WebSocket 层和 Binance 私有回报流订阅 |

`overview.md` 里的「公共约定」适用于所有组件；组件文档只写自己的设计，不重复总览和部署步骤。
