//! LayLine (地脉): the code every Teyvat crate shares. Only code that two or more crates use lives
//! here; the top-level modules must not import each other in a cycle (see `tests/module_dependencies.rs`).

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
pub mod websocket;

// Connectors cast venue u64 ids to usize without checking; every supported target is 64-bit.
const _: () = assert!(size_of::<usize>() >= size_of::<u64>());
