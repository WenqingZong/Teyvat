//! Code shared by the strategies: their config, the provider session, the k line history client, the
//! order state machine and the callback trait.

pub mod client;
pub mod config;
pub mod kline_history;
pub mod order;
pub mod order_request;
mod strategy;

pub use strategy::Strategy;
