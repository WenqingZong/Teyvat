//! Exchange-neutral connector interface and update routing; no venue-specific code belongs here.

use std::future::Future;

use anyhow::Result;
use tokio::runtime::Runtime;
use tokio::sync::mpsc::Sender;
use tracing::{info, warn};

use crate::order_manager::OrderUpdate;
use crate::position_manager::PositionUpdate;
use layline::types::Exchange;

/// One normalized update from an exchange WebSocket connector.
#[derive(Debug)]
pub enum ExchangeUpdate {
    Order(OrderUpdate),
    Position(PositionUpdate),
}

/// One exchange's private WebSocket sessions.
///
/// Private sessions are account-wide: order entry, order updates and position updates are not
/// subscribed per instrument. The connector owns endpoints, authentication and subscriptions; the
/// framework drives the lifecycle and forwards each update to the main thread.
pub trait ExchangeConnector: Send {
    fn connect(&mut self) -> impl Future<Output = Result<()>> + Send;

    fn next_update(&mut self) -> impl Future<Output = Result<ExchangeUpdate>> + Send;
}

/// Connects one exchange connector and forwards its updates to the main thread.
pub(crate) async fn run_connector<Connector: ExchangeConnector>(
    mut connector: Connector,
    updates: Sender<ExchangeUpdate>,
) -> Result<()> {
    connector.connect().await?;
    loop {
        let update = connector.next_update().await?;
        if updates.send(update).await.is_err() {
            info!("connector stopped because the update receiver was dropped");
            return Ok(());
        }
    }
}

/// Spawns one connector task on the non-hot-path runtime.
pub(crate) fn spawn_connector<Connector: ExchangeConnector + 'static>(
    non_hot_path_runtime: &Runtime,
    exchange: Exchange,
    connector: Connector,
    update_sender: Sender<ExchangeUpdate>,
) {
    info!("starting {exchange} connector");
    non_hot_path_runtime.spawn(async move {
        match run_connector(connector, update_sender).await {
            Ok(()) => info!("{exchange} connector stopped"),
            Err(error) => warn!("{exchange} connector stopped with error: {error:#}"),
        }
    });
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use rust_decimal::dec;
    use tokio::sync::mpsc::channel;

    use super::*;
    use crate::order::ExchangeReport;
    use layline::testing::test_instrument;
    use layline::types::{Currency, Exchange, Instrument, UnderlyingType};

    fn instrument() -> Instrument {
        test_instrument(
            Exchange::Binance,
            Currency::Btc,
            Currency::Usdt,
            UnderlyingType::Spot,
        )
    }

    struct MockConnector {
        updates: VecDeque<ExchangeUpdate>,
        connect_count: Arc<AtomicUsize>,
    }

    impl ExchangeConnector for MockConnector {
        fn connect(&mut self) -> impl Future<Output = Result<()>> + Send {
            self.connect_count.fetch_add(1, Ordering::Relaxed);
            async { Ok(()) }
        }

        fn next_update(&mut self) -> impl Future<Output = Result<ExchangeUpdate>> + Send {
            let update_option = self.updates.pop_front();
            async move {
                update_option.ok_or_else(|| anyhow::anyhow!("the mock connector has no updates"))
            }
        }
    }

    #[tokio::test]
    async fn connector_forwards_updates_until_it_errors() {
        let connect_count = Arc::new(AtomicUsize::new(0));
        let order_update = ExchangeUpdate::Order(crate::order_manager::OrderUpdate {
            instrument: instrument(),
            client_order_id: "client-order".to_owned(),
            order_id_option: None,
            report: ExchangeReport::Placed,
        });
        let position_update =
            ExchangeUpdate::Position(crate::position_manager::PositionUpdate::Perpetual {
                instrument: instrument(),
                size: dec!(1),
            });
        let connector = MockConnector {
            updates: VecDeque::from([order_update, position_update]),
            connect_count: Arc::clone(&connect_count),
        };
        let (sender, mut receiver) = channel(2);

        let result = run_connector(connector, sender).await;

        assert!(result.is_err());
        assert_eq!(1, connect_count.load(Ordering::Relaxed));
        assert!(matches!(receiver.try_recv(), Ok(ExchangeUpdate::Order(_))));
        assert!(matches!(
            receiver.try_recv(),
            Ok(ExchangeUpdate::Position(_))
        ));
        assert!(receiver.try_recv().is_err());
    }
}
