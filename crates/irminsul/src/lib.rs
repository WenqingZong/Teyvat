//! Irminsul is Teyvat's ClickHouse access layer.
//!
//! [`IrminsulConfig`] describes and validates a ClickHouse connection. [`IrminsulClient`] wraps
//! the official `clickhouse` crate with inserts, health checks and reachability tracking, and is
//! shared by the services that store process metrics, market data or latency reports.

mod client;
mod config;

pub use client::IrminsulClient;
pub use config::{IrminsulConfig, IrminsulConfigError};
