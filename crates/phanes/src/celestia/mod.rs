//! Celestia service: receives process metrics and latency reports from clients.

pub mod server;

use std::time::Duration;

use axum::Error as AxumError;
use axum::body::Bytes;
use clickhouse::error::Error as ClickHouseError;
use postcard::Error as PostcardError;
use snow::Error as NoiseError;

use crate::clients::ClientName;

/// Why a Celestia connection ended. The wire errors (`Noise`, `Payload`) are flattened in, so a
/// caller never has to unwrap the shared `layline::celestia::CelestiaError`.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ConnectionError {
    #[error("websocket: {0}")]
    WebSocket(#[from] AxumError),
    /// Security events, pushed to the phone with the rejected frame: a failed handshake, a key of
    /// no client or of a client the address does not belong to, or a forged frame.
    #[error("{reason}")]
    Rejected { reason: String, frame: Bytes },
    #[error("noise: {0}")]
    Noise(#[from] NoiseError),
    #[error("payload: {0}")]
    Payload(#[from] PostcardError),
    #[error("storage: {0}")]
    Storage(#[from] ClickHouseError),
    /// The client is known, so a malformed `Hello` is a bug on its side, not a security event.
    #[error("client {client} sent a malformed hello: {error}")]
    MalformedHello {
        client: ClientName,
        error: PostcardError,
    },
    #[error("no message within {0:?}")]
    Timeout(Duration),
    #[error("replaced by a new connection of the same reporter")]
    Replaced,
    #[error("client closed the connection")]
    Closed,
    #[error("unexpected text frame")]
    UnexpectedText,
}
