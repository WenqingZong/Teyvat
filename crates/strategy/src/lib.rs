//! Code shared by the strategies: their config, the provider session and the callback trait.

pub mod client;
pub mod config;
mod strategy;

pub use strategy::Strategy;
