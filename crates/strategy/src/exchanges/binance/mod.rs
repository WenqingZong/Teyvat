//! Binance private user data streams. The WebSocket connection itself is shared through
//! `layline::websocket`; Binance-specific endpoints, signing and listenKey handling live here.

mod endpoint;
mod listen_key;
mod order_entry;
mod signing;
mod user_data;

use std::future::pending;
use std::time::Duration;

use anyhow::{Context, Result};
use tokio::runtime::Handle;
use tracing::info;

use super::super::connector::{ExchangeConnector, ExchangeUpdate};
pub(crate) use endpoint::CONNECTED_APIS;
use layline::gnosis::binance::BinanceApiKey;
use layline::gnosis::client::GnosisClient;
use layline::time::RealClock;
use layline::websocket::{Heartbeat, Keepalive, TungsteniteClient};
use listen_key::HttpListenKeySource;
pub(crate) use order_entry::build_connection as build_order_entry_connection;
use user_data::{FuturesUserDataStream, SpotUserDataStream};

// Binance's Spot WebSocket API documents regular WebSocket ping frames as a valid connectivity
// check and sends its own ping every 20 seconds:
// https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-api.md
// The USDⓈ-M user data stream uses the same WebSocket control frames:
// https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/user-data-streams
pub(super) const HEARTBEAT: Heartbeat = Heartbeat {
    ping_after_idle: Duration::from_secs(10),
    dead_after_silence: Duration::from_secs(30),
    close_timeout: Duration::from_secs(2),
    connect_timeout: Duration::from_secs(10),
    keepalive: Keepalive::PingFrame,
};

/// Binance's private position streams: the spot WebSocket API user data subscription and the
/// USDⓈ-M futures listenKey stream.
pub(crate) struct BinanceConnector {
    demo: bool,
    key_source: GnosisClient,
}

impl BinanceConnector {
    pub(crate) fn new(demo: bool, key_source: GnosisClient) -> Self {
        Self { demo, key_source }
    }
}

impl ExchangeConnector for BinanceConnector {
    async fn connect(&mut self) -> Result<()> {
        let api_key: BinanceApiKey = self
            .key_source
            .fetch(self.demo)
            .await
            .context("failed to fetch the Binance trading gnosis")?;
        info!("fetched the Binance trading gnosis");

        let background_runtime = Handle::current();
        let mut spot_user_data_stream = SpotUserDataStream::new(
            TungsteniteClient::with_background_runtime(background_runtime.clone()),
            HEARTBEAT,
            api_key.clone(),
            self.demo,
            RealClock,
        );
        spot_user_data_stream
            .connect()
            .await
            .context("failed to subscribe to the Binance spot user data stream")?;

        let mut futures_user_data_stream = FuturesUserDataStream::new(
            TungsteniteClient::with_background_runtime(background_runtime),
            HEARTBEAT,
            HttpListenKeySource::new(self.demo),
            api_key.api_key(),
            self.demo,
            RealClock,
        );
        futures_user_data_stream
            .connect()
            .await
            .context("failed to connect to the Binance futures user data stream")?;

        tokio::spawn(spot_user_data_stream.run());
        tokio::spawn(futures_user_data_stream.run());
        Ok(())
    }

    async fn next_update(&mut self) -> Result<ExchangeUpdate> {
        pending().await
    }
}
