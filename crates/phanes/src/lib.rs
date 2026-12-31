//! Phanes is the control plane of Teyvat.
//!
//! One process and listener expose two Noise-encrypted services:
//!
//! - **Gnosis** releases exchange API keys to authenticated clients.
//! - **Celestia** receives process metrics and latency reports over a WebSocket connection and
//!   stores them in ClickHouse.
//!
//! The server also provides `/info`, an IP allow list in release builds, and optional Bark push
//! notifications for access decisions and failures. Request and response types are defined in
//! `layline::gnosis`, `layline::celestia` and `layline::noise`.

pub mod celestia;
pub mod client_filter;
pub mod clients;
pub mod config;
pub mod gnosis;
pub mod notify;
pub mod request_details;
pub mod server;
pub mod service;
