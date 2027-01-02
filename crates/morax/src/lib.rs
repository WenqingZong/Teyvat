//! Morax is the strategy framework for Teyvat.
//!
//! It contains the code shared by processes that consume market data published by
//! `market_data_provider` and, for trading strategies, send orders to exchanges.
//!
//! # Read-only market data consumers
//!
//! Implement [`MarketDataConsumer`] and start the process with [`launch::run_consumer`]. The
//! consumer reads normalized market data from shared-memory rings, and its configuration must not
//! carry trading credentials or an execution core.
//!
//! # Trading strategies
//!
//! Implement [`Strategy`], provide a `strategy.toml`, and start the process with
//! [`launch::run_trading`]. Callbacks run on the strategy's polling thread; the framework owns
//! [`order_manager::OrderManager`] and [`position_manager::PositionManager`] on its behalf.
//! Orders are placed through [`ExecutionContext`].
//!
//! # Modules
//!
//! - [`config`]: the shared `strategy.toml` schema and validation.
//! - [`market_data_provider_client`]: provider subscription and resubscription.
//! - [`kline_history`]: the provider's `/k_line_history` client.
//! - [`order`], [`order_manager`], [`order_rate_limit`], [`order_request`]: the order state
//!   machine, pre-trade checks, order rate limiting and in-flight request tracking.
//! - [`poller_hot_core`], [`protocol`], [`spsc`], [`position_manager`]: the hot-path execution
//!   core and the cross-core protocol and ring buffer.
//! - [`launch`], [`server`]: process bootstrap and the local control API.
//!
//! The market-data types, shared-memory transport and control-plane protocols are in the
//! workspace's [`leyline`] crate.

pub mod config;
mod exchanges;
pub mod kline_history;
pub mod launch;
pub mod market_data_provider_client;
pub mod order;
pub mod order_manager;
pub mod order_rate_limit;
pub mod order_request;
pub mod poller_hot_core;
pub mod position_manager;
pub mod protocol;
pub mod server;
pub mod spsc;
mod strategy_trait;

pub use strategy_trait::{ExecutionContext, MarketDataConsumer, Strategy};
