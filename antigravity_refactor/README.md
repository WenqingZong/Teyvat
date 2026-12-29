# Teyvat 重构交接文档（`layline` + `market_data_provider`）

本目录归档了针对 `layline` 与 `market_data_provider` 的深度 HFT 架构与 Rust 工程审计结论、双方对齐的重构方案、4 批次正交执行计划以及验收标准，供后续批次交接与最终验收使用。

## 文档索引

- [`audit_findings.md`](audit_findings.md)：13 项审计发现的完整问题清单、根因分析及双方确认的处理决策（含明确保留项与不改动边界）。
- [`refactor_plan.md`](refactor_plan.md)：4 个正交重构批次的详细设计、数据结构契约、跨 crate 影响面与逐批验收标准。
- [`study_guide_phase_1.md`](study_guide_phase_1.md)：批次 1 深度复盘学习资料（跨进程 SHM UB、Seqlock 内存模型、全局 SPMC 与 `FixedDecimal`）。
- [`study_guide_phase_2.md`](study_guide_phase_2.md)：批次 2 深度复盘学习资料（单调时钟体系、Linux `SO_TIMESTAMPING` / `CMSG_*`、`TCP_INFO` 替代 Netlink 与 `layline` 基础设施清理）。
- [`study_guide_phase_3.md`](study_guide_phase_3.md)：批次 3 深度复盘学习资料（5000 档连续数组盘口状态机、影子对账、3 个协议真 Bug 与订阅路由/分片/取消安全）。
- [`study_guide_phase_4.md`](study_guide_phase_4.md)：批次 4 深度复盘学习资料（热核非阻塞重连、`SO_BUSY_POLL` 替代假忙轮询与有界公平批处理）。

## 执行与交接纪律

1. **严格遵守根目录 [`AGENTS.md`](../AGENTS.md)**：
   - 严禁运行 `git commit` 或 `git push`（除非用户针对某次具名变更明确授权）。
   - 每批次完成后必须停止，等待用户逐行 review。
   - 严格满足零警告、import 三段分组（std → 第三方 → 本仓库）、格式串风格一致、模块无环、无 `unwrap_used`/`print_stdout`/`print_stderr`/`dbg_macro`、`Result` 绑定以 `_result` 结尾、`Option` 绑定以 `_option` 结尾等规范。
   - 同步更新 `architecture/` 文档，确保注释与实现 100% 一致。
2. **每批次全局验收门禁**（必须在项目根目录全部通过）：
   ```bash
   cargo fmt --all --check
   cargo clippy --workspace --all-targets
   cargo test --workspace
   cargo test --workspace --test module_dependencies --test import_groups --test format_strings
   cargo shear
   cargo build --bins --examples
   ```
   （若环境安装了 `cargo-llvm-cov`，合并前确认行覆盖率 ≥ 90%。）

## 批次进度追踪

| 批次 | 内容 | 状态 |
|---|---|---|
| 批次 1 | `FixedDecimal(i64)` 定点数 + 无 UB 全局 SPMC 定长槽 Seqlock Ring + 写端/读端与下游适配 | 已完成（已推送 `antigravity_refactor_phase_1`） |
| 批次 2 | 单调时钟体系 + 网络时间戳修正 + `process_metrics` `TCP_INFO` + `layline` 基础设施清理 | 已完成（已推送 `antigravity_refactor_phase_2`） |
| 批次 3 | Spot `OrderBookState` 重写（5000 档 + 错峰对账 + 校验）+ 3 个非 Fail-Fast 真 Bug 修复 + 路由僵尸订阅与连接池限流 | 已完成（已推送 `antigravity_refactor_phase_3`） |
| 批次 4 | 热核 I/O 引擎去阻塞（控制面剥离热核 + `SO_BUSY_POLL` + 有界批量排空） | 已完成（已推送 `antigravity_refactor_phase_4`） |
