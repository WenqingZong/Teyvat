//! Layline is the shared foundation of the Teyvat workspace.
//!
//! It holds the contracts and utilities used by more than one crate: the market-data model
//! ([`types`]), the provider HTTP API ([`provider_api`]), the shared-memory ring transport
//! ([`shared_memory`]), the control-plane protocols ([`gnosis`], [`celestia`], [`noise`]), and
//! common infrastructure such as logging, configuration helpers, secrets, rate limiting, HTTP and
//! WebSocket clients, JSON response helpers, process metrics and CPU affinity.
//!
//! Only code that at least two crates use belongs here. The top-level modules are acyclic; the
//! workspace's source checks enforce that. See each module's documentation for the types and
//! invariants it owns.

pub mod affinity;
pub mod backoff;
pub mod bark;
pub mod build;
pub mod celestia;
pub mod config;
pub mod gnosis;
pub mod http;
pub mod logging;
pub mod noise;
pub mod process_metrics;
pub mod provider_api;
pub mod rate_limit;
pub mod rest;
pub mod secrets;
pub mod shared_memory;
pub mod shutdown;
#[cfg(any(test, feature = "testing"))]
pub mod testing;
pub mod time;
pub mod types;
pub mod utils;
pub mod websocket;

// Connectors cast venue u64 ids to usize without checking; every supported target is 64-bit.
const _: () = assert!(size_of::<usize>() >= size_of::<u64>());
