//! Market data provider for Teyvat.
//!
//! The provider connects to exchange market-data streams, normalizes them into the types from
//! `leyline::types`, and publishes them through shared-memory SPMC rings. Strategies use the
//! local HTTP API described by `leyline::provider_api` to subscribe to topics and keep their
//! leases alive; historical K lines are fetched through the same API.
//!
//! The crate contains the HTTP server, subscription coordinator, exchange connectors and the
//! per-exchange worker threads. Runtime configuration is in [`config`]; the binary entry point is
//! `src/bin/market_data_provider.rs`.

pub mod aggregation;
mod alert;
pub mod config;
mod exchanges;
pub mod exit_reason;
mod gnosis_client;
mod order_book_state;
pub mod server;
mod utils;

/// Where `server::run` creates the rings. Linux keeps them on tmpfs; every other platform is a
/// local development build without one, so the rings go under the repository's `tmp/`, which git
/// ignores. Production is always Linux.
#[cfg(target_os = "linux")]
pub const DEFAULT_ROOT_DIRECTORY: &str = "/dev/shm/market_data_provider";
#[cfg(not(target_os = "linux"))]
pub const DEFAULT_ROOT_DIRECTORY: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../tmp/market_data_provider"
);
