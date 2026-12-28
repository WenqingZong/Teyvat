//! Code shared by the strategies and market data consumers: their config, provider session, k line
//! history client, order state machine, lock-free cross-core SPSC ring, Sans-I/O hot-path engines
//! and two-core execution scaffold.

pub mod client;
pub mod config;
pub mod engine;
mod exchanges;
pub mod framework;
pub mod kline_history;
pub mod order;
pub mod order_manager;
pub mod order_request;
pub mod position_manager;
pub mod protocol;
pub mod server;
pub mod spsc;
mod strategy_trait;

pub use strategy_trait::{ExecutionContext, MarketDataConsumer, Strategy};
