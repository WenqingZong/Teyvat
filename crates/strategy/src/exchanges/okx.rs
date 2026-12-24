use anyhow::Result;
use tracing::info;

use crate::connector::{ExchangeConnector, ExchangeUpdate};
use layline::types::ConnectedApi;

pub(super) const CONNECTED_APIS: &[ConnectedApi] = &[];

/// Placeholder for the OKX private WebSocket connector.
pub(crate) struct OkxConnector {
    demo: bool,
}

impl OkxConnector {
    pub(crate) fn new(demo: bool) -> Self {
        Self { demo }
    }
}

impl ExchangeConnector for OkxConnector {
    async fn connect(&mut self) -> Result<()> {
        let demo = self.demo;
        info!("OKX dummy connector: connect order-entry WebSocket endpoint in demo={demo}");
        info!(
            "OKX dummy connector: connect order and position update WebSocket endpoint in demo={demo}"
        );
        info!("OKX dummy connector: connected, waiting for order and position updates");
        Ok(())
    }

    async fn next_update(&mut self) -> Result<ExchangeUpdate> {
        std::future::pending::<Result<ExchangeUpdate>>().await
    }
}
