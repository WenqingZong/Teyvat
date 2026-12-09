//! Where Celestia batches are persisted before they are acknowledged.

mod clickhouse;
mod config;

pub use clickhouse::ClickHouseStore;

pub use config::{ClickHouseConfig, ClickHouseConfigError};
