//! Code shared by the strategies: their config, the provider session, the k line history client, the
//! order state machine and the callback trait.

pub mod client;
pub mod config;
pub mod connector;
mod exchanges;
pub mod framework;
pub mod kline_history;
pub mod order;
mod order_entry;
pub mod order_manager;
pub mod order_request;
pub mod position_manager;
pub mod server;
mod strategy_trait;

pub use strategy_trait::Strategy;
