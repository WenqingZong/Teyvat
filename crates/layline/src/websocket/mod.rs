//! The WebSocket connection layer shared by the market data provider and strategies. Nothing here
//! knows about a particular venue.

pub use tokio_tungstenite::tungstenite::Message;

mod client;
mod connection;
pub mod testing;
mod transport;

pub use client::{Header, ReceivedFrame, TungsteniteClient, WebSocketClient, WebSocketTarget};
pub use connection::{Heartbeat, Keepalive, ReceivedMessage, WebSocketConnection};
