# Teyvat

Teyvat is a Rust workspace for low-latency market data distribution, strategy execution and process observability. Market data is normalized once, published into shared-memory rings, and consumed by strategy processes without traversing the network stack. A separate control plane releases exchange credentials and collects runtime metrics.

## Overview

```mermaid
flowchart LR
    Exchanges["Exchanges"]
    MDP["market_data_provider"]
    Strategies["strategies (morax)"]
    Phanes["phanes (control plane)"]
    ClickHouse["ClickHouse"]

    Exchanges -- "market data (WebSocket / REST)" --> MDP
    MDP -- "shared-memory rings" --> Strategies
    Strategies -- "order entry / private streams" --> Exchanges
    MDP -- "API key requests (Gnosis), process metrics (Celestia)" --> Phanes
    Strategies -- "API key requests (Gnosis), process metrics / latency reports (Celestia)" --> Phanes
    Phanes -- "writes" --> ClickHouse
```

- **Live and demo environments:** each provider and strategy selects live or demo-trading venues via `demo = false | true`; a provider refuses any strategy configured for the opposite environment.
- **Low-speed and high-speed operating modes:** omitting `[affinity]` runs in `low_speed` mode (event-driven I/O and 10 ms idle sleeps suited for low-frequency strategies on small cloud VMs with minimal CPU usage); configuring `[affinity]` runs in `high_speed` mode (dedicated pinned cores and 100% busy polling for latency-sensitive trading). The provider and every strategy on the same host must use the same mode, or the connection is refused.
- **Market data:** exchanges → `market_data_provider` → shared-memory rings → strategies.
- **Trading:** strategies connect directly to exchanges for order entry and private user-data streams; the provider does not send orders.
- **Control plane:** both the provider and strategies request API keys from Phanes (Gnosis) and send process metrics — and, for latency-measuring strategies, latency reports — to Phanes (Celestia). Phanes writes the received data to ClickHouse.
- **market_data_provider** connects to exchanges, normalizes its data and publishes it into shared-memory rings. Strategies subscribe through a local HTTP API with leases, and can fetch K-line history from the same service.
- **morax** is the strategy framework: shared configuration, provider subscription and K-line history clients, the order state machine and in-flight request tracking, lock-free cross-core SPSC queues, hot-path polling engines, the shared WebSocket execution scaffold and Binance private streams.
- **phanes** is the control plane. Gnosis releases exchange API keys to authenticated clients; Celestia receives process metrics and latency reports over an encrypted WebSocket and stores them in ClickHouse. It also provides `/info`, an IP allow list and optional push notifications.
- **layline** is the shared library: market data types, shared-memory ring format, provider HTTP contract, control-plane protocols, logging, secrets, rate limiting, process metrics and CPU affinity.
- **irminsul** is the ClickHouse client and configuration.
- **layline-testing** contains source checks used by the tests of every crate.

The production code targets Linux. Shared-memory rings, CPU affinity and process metrics use Linux-specific APIs; local development is possible on other platforms for the parts that do not.

## Performance

The benchmark ran on a dual-socket X99 host with two Intel Xeon E5-2680 v4 CPUs (28 physical cores / 56 threads, two NUMA nodes, 16 GB RAM, Debian 13, Linux 6.12). The kernel is booted with `isolcpus=1-4,29-32 nohz_full=1-4,29-32 rcu_nocbs=1-4,29-32 irqaffinity=0,5-28,33-55`.

Provider and analyzer threads were placed on NUMA node 0 (CPUs `0-13,28-41`):

- `market_data_provider`: `exchange_workers.Binance = [1, 2, 3]`, giving three busy-polling workers on isolated CPUs 1, 2 and 3 for BBO, trades/order books, and prices/K lines.
- `latency_analyzer`: `poller = 4`, on isolated CPU 4.
- Housekeeping threads for both processes: `0,5-13,28,33-41` (non-isolated CPUs on node 0).

The provider and analyzer were release builds, with a debug `phanes` for API-key delivery and metrics. The workload was live Binance data: 1,414 topics across 13 shared-memory rings. The run lasted 24 hours (8,640 windows of 10 seconds, 306,196,050 samples), with 0% host CPU steal and the three workers plus the analyzer poller busy at 100% CPU.

All-rings latency in microseconds:

| Path | p50 | p99 | p99.9 |
|---|---:|---:|---:|
| Provider: wait | 19.33 | 68.35 | 89.86 |
| Provider: decode | 0.28 | 6.81 | 9.97 |
| Provider: parse | 0.63 | 1.33 | 1.69 |
| Provider: queue | 12.26 | 76.73 | 110.72 |
| Provider total: kernel receive → just before the ring write | 37.98 | 157.31 | 185.47 |
| Transport: shared-memory publish → strategy read | 0.34 | 1.38 | 5.28 |
| Strategy parse | 0.05 | 0.09 | 0.17 |
| Internal total: kernel receive → strategy recording | 38.69 | 158.21 | 186.50 |

The provider path includes waiting for a CPU slot plus decoding, parsing and queueing; the internal path adds shared-memory transport and strategy-side parsing. These are single-host measurements on the stated workload; absolute numbers depend on the exchange feed, CPU topology and clock configuration.

## Repository layout

The workspace root is also the `teyvat` package, which defines every binary.

| Binary | Purpose |
|---|---|
| `phanes` | Control plane: releases API keys and receives metrics and latency reports |
| `market_data_provider` | Exchange market data to shared-memory rings |
| `latency_analyzer` | Read-only consumer that measures and reports market data latency |
| `latency_baseline` | Standalone Binance BBO latency reference probe |
| `affinity_validator` | Checks CPU affinity configurations against the host |
| `market_data_recorder` | Records K lines and order books to ClickHouse |
| `strategy_scaffold` | Development scaffold for the strategy execution framework |
| `random_strategy` | Development strategy that places and cancels demo orders |

Library crates:

| Crate | Purpose |
|---|---|
| `layline` | Shared market data, transport, protocols and infrastructure |
| `irminsul` | ClickHouse client and configuration |
| `morax` | Strategy framework and execution scaffold |
| `market_data_provider` | Market data provider implementation |
| `phanes` | Control plane implementation |
| `layline-testing` | Test-only source checks |

## Building and testing

The workspace uses Rust edition 2024.

```bash
cargo build --release --bins
cargo test --workspace
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo doc --workspace --no-deps --open
```

Configuration is read from chmod 600 TOML files; the services do not read environment variables. Deployment examples and configuration templates are under [`deploy/`](deploy/README.md).

## Documentation

| Location | Audience | Content |
|---|---|---|
| [`README.md`](README.md) | Users and contributors | Project overview and repository layout |
| Rustdoc (`cargo doc`) | Users and contributors | Crate and API documentation |
| [`architecture/`](architecture/README.md) | Maintainers | Implemented design notes and invariants |
| [`plan/`](plan/README.md) | Maintainers | Unimplemented designs, constraints and open questions |
| [`deploy/`](deploy/README.md) | Operators | Deployment scripts, configuration templates and steps |
| [`AGENTS.md`](AGENTS.md) | Coding agents | Working rules and coding standards |

## Status

The project is under active development. Binance market data and order entry are implemented. The OKX connector is a synthetic placeholder, and exchange order responses and private user-data events are not yet parsed into the order state machine. See [`plan/`](plan/README.md) for the current gaps.

## License

[MITNC-1.0](LICENSE)

## Naming

Teyvat and several crate names are taken from Genshin Impact. In that setting, Teyvat is the world, Layline is the world's ley-line network, Celestia is the heavens, Irminsul is the world tree, Phanes is the creator, and Morax is the god of contracts and wealth. These names are a naming theme only; this project is not affiliated with the game.
