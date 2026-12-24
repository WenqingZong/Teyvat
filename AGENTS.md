# AGENTS.md

Instructions for AI agents (DSH) working on Teyvat, the single repository of a personal quant
trading system (names come from Genshin Impact). Read [`README.md`](README.md) for the human
overview, then the component's file in `architecture/` before changing it. `plan/` holds designs
that are not implemented yet; `deploy/` holds the human deployment steps.

## Where things are

One Cargo workspace (edition 2024, resolver 3). The root manifest is also the `teyvat` package,
which defines **every binary and example**, so `cargo build --release --bins --examples` builds
them all. All other code lives in library crates under `crates/`:

| Crate | Role |
|---|---|
| `phanes` | Control centre: Gnosis releases API keys, Celestia receives process metrics and latency reports. |
| `market_data_provider` | Connects to exchanges and publishes market data to strategies over shared memory. |
| `strategy` | Code every strategy shares: `strategy.toml` config, provider session, kline history, order state machine, in-flight request manager, the market data callback, the shared WebSocket execution scaffold and Binance's private position streams. |
| `layline` | LayLine (地脉): the code every other crate shares. |
| `irminsul` | Irminsul (世界树): ClickHouse client and config shared by services. |
| `layline-testing` | Dev-only source checks shared by the tests; never a production dependency. |

Venue-specific connector code lives under the owning service's `src/exchanges/`; exchange-agnostic code stays outside it.

Crates hold code only. Everything else lives at the top level: `architecture/` (implemented
design), `plan/` (unimplemented design), `deploy/` (deployment), `examples/` (smoke-test tools),
`src/bin/` (the service entry points). The machines and their roles are in `README.md`; details
are in [`architecture/overview.md`](architecture/overview.md).

Private strategies will later join as a git submodule outside `crates/` (e.g. `strategies/`),
listed in the workspace's `exclude` and keeping their own `Cargo.lock`.

## Documentation rules

- **README.md** is for humans: the whole system at a glance, no implementation detail.
- **`architecture/`** is for AI: how the implemented system works, its invariants and code
  structure. Read the relevant file before changing a component and update it in the same change.
- **`plan/`** is for AI: features not yet implemented and open design questions. Items marked
  【待定】 need the user's decision first. When something is implemented, move its description to
  `architecture/` and drop it from `plan/`.
- **`deploy/`** is for humans: the steps and scripts to deploy each service.
- This file is the agent's working rules. It is in English; `README.md`, `architecture/`,
  `plan/` and `deploy/README.md` are in Chinese. Crates contain no docs; no other file is named
  after an agent.
- **Current version only:** the system is in development and promises nothing to anyone, so code,
  deploy scripts and docs serve only the current version: no backward compatibility, no detection
  of old formats, no migration steps. A reader must understand what code does and why it exists
  without consulting git history; a one-off migration note belongs in the PR description.
- **Comments explain why, and must match the code.** A comment that describes an older behaviour,
  a removed field or a stale number is a bug: fix the comment, not the code.
- **Pull request descriptions on GitHub are written in English**, whatever language the
  discussion around them uses.

## Review workflow

The user reviews every change line by line. Unless the user explicitly allows a commit or push for
one named change, never run `git commit` or `git push` (including `--amend` or a force-push); that
permission ends with that change. `git add`, `git stash` and `git diff` are fine, and finished work
stays in the working tree.

The user leaves review comments in code as `AI TODO:` comments. Treat each one as a review request:
either fix it and remove the comment, or reply with a concrete reason the proposal would make the
code worse, plus a simpler alternative; never silently ignore one. The user decides whether that
reason is acceptable.

## Commands

Run from the workspace root.

```bash
cargo build --release --bins --examples       # every binary and example (the teyvat package)
cargo clippy --workspace --all-targets
cargo fmt --all
cargo test --workspace                        # unit, integration and example tests of every crate
cargo test -p <crate> <name> -- --nocapture   # one test
cargo shear                                   # unused and misplaced dependencies; CI fails if any
cargo test --workspace --test module_dependencies --test import_groups --test format_strings
cargo llvm-cov --workspace --summary-only     # line coverage; CI requires 90%
cargo bench -p market_data_provider           # criterion latency benches
deploy/phanes/phanes.sh install               # deploy; see deploy/README.md
```

CI (`.github/workflows/rust_ci.yml`) runs fmt, clippy, Cargo's unused-dependency lints, cargo-shear,
the module cycle, import grouping and format string checks, tests and coverage with
`RUSTFLAGS=-Dwarnings`. Dependabot opens dependency PRs daily.

## Coding standards

- **Zero diagnostics:** `cargo check --workspace --all-targets` and
  `cargo clippy --workspace --all-targets` must produce no warnings or errors, and
  `cargo fmt --all --check` must pass. The only exception is a clippy lint whose fix would need a
  large, sweeping change; leave it, and call it out explicitly. Run `cargo test --workspace`
  before declaring any change done.
- **Workspace lints** (`[workspace.lints.clippy]`, inherited by every crate through
  `[lints] workspace = true`): `unwrap_used`, `print_stdout`, `print_stderr` and `dbg_macro` are
  denied, in tests too. Use `expect("reason")` where a failure is a bug. Cargo's own
  `unused_dependencies` and `unused_workspace_dependencies` lints are denied the same way.
- **Dependencies:** versions are declared once in `[workspace.dependencies]`; crates use
  `<name>.workspace = true` and add features locally.
- **Compiler over convention:** whatever rustc, clippy or cargo can enforce is enforced by them,
  not by a comment saying "never do X": visibility, `#[cfg]`, types, lints, exhaustive matches.
  Where no compiler mechanism exists, a test enforces it.
- **No module cycles:** every crate has `tests/module_dependencies.rs`, which calls
  `layline_testing::assert_acyclic_modules`; top-level modules must not import each other in a
  cycle. Shared names such as Phanes' `Service` live in a leaf module, not in the module that
  composes everything.
- **What goes in layline:** only code that two or more crates use today; code one crate uses stays
  in that crate until a second one needs it. layline is one crate without feature flags; its
  modules are listed in `architecture/overview.md`. `layline::testing` holds the test fixtures
  every crate's tests share and is public because of that, so only convention keeps production
  code from calling it.
- **Logging:** only `tracing`. Import the macros at the top of the file
  (`use tracing::{info, warn};`) and write `info!`, not `tracing::info!`. Binaries and examples
  call `layline::logging::init_tracing()` once and keep the returned guard alive until exit,
  because dropping it flushes buffered lines.
- **Imports:** no long inline paths such as `std::fs::read_to_string` or `snow::Builder`; `use`
  them at the top of the file, and rename clashes with clear aliases (`IoError`, `TomlError`).
  Group `use` items in three blocks separated by one blank line: the standard library (`std`,
  `core`, `alloc`), then third-party crates, then this repository (`crate`, `self`, `super`,
  workspace crates such as `layline`, child modules); rustfmt sorts within each block. Every
  package's `tests/import_groups.rs` (`layline_testing::assert_grouped_imports`) enforces it.
- **Format strings:** one placeholder style per string: never mix positional (`{}`, `{:?}`,
  `{0}`) with named (`{name}`). Bind an expression such as `path.display()` to a local first, then
  inline it (`let path = path.display(); info!("loaded {path}: {config:#?}");`); in a `thiserror`
  attribute, where no local can be bound, use a named field or a named argument. Every package's
  `tests/format_strings.rs` (`layline_testing::assert_consistent_format_strings`) enforces it.
- **Naming:** names are spelled out, never abbreviated. A binding (variable, parameter, closure
  or loop variable, pattern) whose type is `Result` ends in `_result`, and one whose type is
  `Option` ends in `_option`; unwrapped values take no suffix. A timestamp or time span held as a
  raw integer names its unit (`exchange_time_nanoseconds`); `Duration` and `Instant` need none.
- **No magic numbers:** define named constants.
- **Types:** no generic parameters for show (such as `impl Into<String>`) when they buy nothing;
  keep parameters of the same kind the same type; prefer semantic types (`Url`, `SecretString`,
  `StatusCode`), even when that needs a hand-written serde adapter.
- **Errors:** `thiserror` enums for errors callers match on; `anyhow::Result` for any other error;
  never `Box<dyn Error>`.
- **Secrets:** never log a secret. Hold secrets in memory with `secrecy` (`SecretString`,
  `SecretBox<T>`), not `zeroize::Zeroizing`. Config files with credentials and private key files
  must be chmod 600 (`layline::secrets::read_secret_file` refuses anything else). No secret, real
  key or credential ever enters git, logs or examples; `deploy/phanes/phanes.example.toml` holds
  only placeholders. Noise public keys are held in `SecretBox<StaticKey>` like private keys, and
  never logged: harmless if leaked, but kept from everyone outside the allow list. Every gnosis
  (API key) Phanes releases is a `GnosisId` in `layline::gnosis`, and each id holds one
  `deny_unknown_fields` key type, defined in that exchange's file
  (`layline/src/gnosis/binance.rs`): Phanes reads them from the `[gnoses]` table of
  `phanes.toml`, so serde checks them at startup. Config parse errors never quote the file.
- **Config:** each service reads its config from chmod 600 TOML files through
  `layline::secrets::read_secret_toml`, never from environment variables. Strategies share one
  format, `strategy.toml`; market_data_recorder's ClickHouse connection is a separate file passed
  with `--irminsul-config`. A strategy's own tuning knobs stay command-line arguments.
- **Clock source:** wall-clock timestamps come from
  `layline::time::get_current_timestamp_nanoseconds()` (`SystemTime`, `CLOCK_REALTIME`, a
  `NonZeroU64`); hot paths use it as a plain integer and never format dates.
- **Commits:** Conventional Commits.

## Environment

DSH itself runs on the user's Ubuntu Server as the systemd user service `dsh-web` (linger
enabled), so sessions, scheduled tasks and agent turns keep running when no browser is
connected; closing the web page on another machine does not stop them.

### Network (development machine)

The development machine is in mainland China and cannot reach the venues directly. A VPN proxy
listens on port 8080 (HTTP) and port 1080 (SOCKS5); export these before any command that fetches a
venue page or API:

```bash
export http_proxy="http://127.0.0.1:8080"
export https_proxy="http://127.0.0.1:8080"
export all_proxy="socks5://127.0.0.1:1080"
```

This applies to the development machine only. Trading hosts reach the venues without a proxy.

### RedmiBook operations

- Grafana runs on `127.0.0.1:3000` and is configured for anonymous read-only access: viewing
  dashboards needs no login, and the UI cannot modify them.
- `clickhouse-client` can be run through the `RedmiBook` SSH alias as the read-only user on the
  `Celestia` database. The credentials and Grafana URL are in
  `~/.config/teyvat/redmibook.env` (600, outside the repository); load it with
  `set -a; . ~/.config/teyvat/redmibook.env; set +a`.
- The RedmiBook SSH wrapper rejects shell metacharacters in the remote command. Quote-free queries
  such as `--query=SELECT+1` work, but SQL containing quotes, parentheses or `*` does not.
