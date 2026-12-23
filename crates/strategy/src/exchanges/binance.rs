use anyhow::Result;
use tracing::info;

use crate::connector::{ExchangeConnector, ExchangeUpdate};

/// Placeholder for the Binance private WebSocket connector.
pub(crate) struct BinanceConnector {
    demo: bool,
}

impl BinanceConnector {
    pub(crate) fn new(demo: bool) -> Self {
        Self { demo }
    }
}

impl ExchangeConnector for BinanceConnector {
    async fn connect(&mut self) -> Result<()> {
        let demo = self.demo;
        info!("Binance dummy connector: connect order-entry WebSocket endpoint in demo={demo}");
        info!(
            "Binance dummy connector: connect order and position update WebSocket endpoint in demo={demo}"
        );
        info!("Binance dummy connector: connected, waiting for order and position updates");
        Ok(())
    }

    async fn next_update(&mut self) -> Result<ExchangeUpdate> {
        std::future::pending::<Result<ExchangeUpdate>>().await
    }
}
