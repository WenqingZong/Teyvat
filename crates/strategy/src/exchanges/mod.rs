//! Venue-specific private WebSocket connectors; exchange-specific code belongs here.

mod binance;
mod okx;

use std::time::Duration;

use anyhow::{Result, bail};
use tokio::runtime::Runtime;
use tokio::sync::mpsc::{Sender, UnboundedReceiver, unbounded_channel};
use tokio::time::sleep;
use tracing::{info, warn};

use crate::connector::{ExchangeUpdate, spawn_connector};
use crate::order_entry::{
    OrderEntryBackgroundHandle, OrderEntryConnectRequest, OrderEntryEvent, OrderEntryKey,
    OrderEntrySession,
};
use binance::BinanceConnector;
use layline::backoff::exponential_backoff;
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

const ORDER_ENTRY_FIRST_RETRY_DELAY: Duration = Duration::from_secs(1);
const ORDER_ENTRY_MAX_RETRY_DELAY: Duration = Duration::from_secs(60);

/// Starts the background service that builds order entry connections and hands them to the main
/// thread. It never touches a connection after handing it over.
pub(crate) fn spawn_order_entry_service(
    non_hot_path_runtime: &Runtime,
    demo: bool,
    gnosis_client: &GnosisClient,
) -> (
    OrderEntryBackgroundHandle,
    UnboundedReceiver<OrderEntryEvent>,
) {
    let (request_sender, mut request_receiver) = unbounded_channel::<OrderEntryConnectRequest>();
    // AI TODO: 按照我们之前说的, OrderEntryEvent需要改名成OrderEntrySession, 所以这里的event sender, event receiver也要相应的改动.
    let (event_sender, event_receiver) = unbounded_channel();
    let gnosis_client = gnosis_client.clone();
    non_hot_path_runtime.spawn(async move {
        while let Some(request) = request_receiver.recv().await {
            let event_sender = event_sender.clone();
            let gnosis_client = gnosis_client.clone();
            tokio::spawn(async move {
                let mut attempts = 0u32;
                loop {
                    attempts = attempts.saturating_add(1);
                    match build_order_entry_session(request.key, demo, gnosis_client.clone()).await
                    {
                        Ok(session) => {
                            info!(
                                "order entry connection ready for {:?} {:?}, generation {}",
                                request.key.exchange,
                                request.key.underlying_type,
                                request.generation
                            );
                            let _ = event_sender.send(OrderEntryEvent {
                                key: request.key,
                                generation: request.generation,
                                session,
                            });
                            break;
                        }
                        Err(error) => {
                            let exchange = request.key.exchange;
                            let underlying_type = request.key.underlying_type;
                            warn!(
                                "order entry connection for {exchange:?} {underlying_type:?} failed: {error:#}"
                            );
                            let delay = exponential_backoff(
                                attempts,
                                ORDER_ENTRY_FIRST_RETRY_DELAY,
                                ORDER_ENTRY_MAX_RETRY_DELAY,
                            );
                            sleep(delay).await;
                        }
                    }
                }
            });
        }
    });
    (
        OrderEntryBackgroundHandle::new(request_sender),
        event_receiver,
    )
}

async fn build_order_entry_session(
    key: OrderEntryKey,
    demo: bool,
    gnosis_client: GnosisClient,
) -> Result<Box<dyn OrderEntrySession>> {
    match key.exchange {
        Exchange::Binance => binance::build_order_entry_session(key, demo, gnosis_client).await,
        Exchange::Okx => bail!("OKX order entry is not implemented"),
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
