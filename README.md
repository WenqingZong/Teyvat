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

On an X99 platform with an Intel Xeon E5 CPU, the benchmark subscribes to 1,400+ Binance topics across 13 shared-memory rings and pins four hot cores: three market-data worker threads (BBO, trades/order books, and prices/K lines) and one latency-analyzer polling thread. In a 10-minute run (60 windows of 10 seconds, median throughput about 5,500 messages/s, 0% host CPU steal), it measured:

| Path | p50 | p99 | p99.9 |
|---|---:|---:|---:|
| Provider: kernel receive → just before the ring write | 34.2 µs | 180.6 µs | 243.1 µs |
| Internal: kernel receive → strategy recording | 35.7 µs | 187.5 µs | 245.1 µs |
| Transport: shared-memory publish → strategy read | 0.47 µs | 2.74 µs | 5.54 µs |

The provider path includes waiting for a CPU slot plus decoding, parsing and queueing; the internal path adds shared-memory transport and strategy-side parsing. The benchmark processed about 3.4 million samples in the ten-minute window. These are single-host measurements on the stated workload; absolute numbers depend on the exchange feed, CPU topology and clock configuration.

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
