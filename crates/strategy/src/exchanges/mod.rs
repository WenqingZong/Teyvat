//! Venue-specific private WebSocket connectors; exchange-specific code belongs here.

mod binance;
mod okx;

use tokio::runtime::Runtime;
use tokio::sync::mpsc::Sender;

use crate::connector::{ExchangeUpdate, spawn_connector};
use binance::BinanceConnector;
use layline::gnosis::client::GnosisClient;
use layline::provider_api::ConnectedApis;
use layline::types::Exchange;
use okx::OkxConnector;

// Venue implementations depend on the connector interface; this factory is the only place that
// knows the concrete connectors. Keeping the match here also keeps connector.rs venue-agnostic.
/// Starts the connector for an exchange.
pub(crate) fn spawn_exchange_connector(
    non_hot_path_runtime: &Runtime,
    exchange: Exchange,
    demo: bool,
    gnosis_client: &GnosisClient,
    update_sender: Sender<ExchangeUpdate>,
) {
    match exchange {
        Exchange::Binance => spawn_connector(
            non_hot_path_runtime,
            exchange,
            BinanceConnector::new(demo, gnosis_client.clone()),
            update_sender,
        ),
        Exchange::Okx => spawn_connector(
            non_hot_path_runtime,
            exchange,
            OkxConnector::new(demo),
            update_sender,
        ),
    }
}

pub(crate) fn connected_apis() -> ConnectedApis {
    ConnectedApis::from([
        (Exchange::Binance, binance::CONNECTED_APIS),
        (Exchange::Okx, okx::CONNECTED_APIS),
    ])
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::sync::mpsc::channel;
    use tokio::time::timeout;

    use super::*;
    use crate::connector::run_connector;

    #[tokio::test]
    async fn okx_connector_remains_connected() {
        let (okx_sender, _okx_receiver) = channel(1);
        assert!(
            timeout(
                Duration::from_millis(50),
                run_connector(OkxConnector::new(false), okx_sender),
            )
            .await
            .is_err()
        );
    }
}
