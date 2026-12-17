//! Code shared by the strategies: their config, the provider session, the k line history client and
//! the callback trait.

pub mod client;
pub mod config;
pub mod kline_history;
mod strategy;

pub use strategy::Strategy;
