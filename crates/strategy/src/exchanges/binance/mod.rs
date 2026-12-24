//! Binance private user data streams. The WebSocket connection itself is shared through
//! `layline::websocket`; Binance-specific endpoints, signing and listenKey handling live here.

mod listen_key;
mod signing;
mod user_data;

use std::future::pending;
use std::time::Duration;

use anyhow::{Context, Result};
use tokio::runtime::Handle;
use tracing::info;

use super::super::connector::{ExchangeConnector, ExchangeUpdate};
use layline::gnosis::binance::BinanceApiKey;
use layline::gnosis::client::GnosisClient;
use layline::time::RealClock;
use layline::websocket::{Heartbeat, Keepalive, TungsteniteClient};
use listen_key::HttpListenKeySource;
use user_data::{FuturesUserData, SpotUserData};

// AI TODO: 这里, 你选的keep alive方式是ping frame, 请在注释里添加相应的文档链接, 否则我无法相信这是正确的.
const HEARTBEAT: Heartbeat = Heartbeat {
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
        // AI TODO: 这里需要改名成spot user data, 否则读起来完全看不懂
        let mut spot = SpotUserData::new(
            TungsteniteClient::with_background_runtime_without_receive_timestamps(
                background_runtime.clone(),
            ),
            HEARTBEAT,
            api_key.clone(),
            self.demo,
            RealClock,
        );
        spot.connect()
            .await
            .context("failed to subscribe to the Binance spot user data stream")?;

        let mut futures = FuturesUserData::new(
            TungsteniteClient::with_background_runtime_without_receive_timestamps(
                background_runtime,
            ),
            HEARTBEAT,
            HttpListenKeySource::new(self.demo),
            api_key.api_key(),
            self.demo,
            RealClock,
        );
        futures
            .connect()
            .await
            .context("failed to connect to the Binance futures user data stream")?;

        tokio::spawn(spot.run());
        tokio::spawn(futures.run());
        Ok(())
    }

    async fn next_update(&mut self) -> Result<ExchangeUpdate> {
        pending().await
    }
}
