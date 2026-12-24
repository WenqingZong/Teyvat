use std::collections::{BTreeSet, HashSet};
use std::time::Instant;

use anyhow::{Context, Result};
use tokio::runtime::Builder as RuntimeBuilder;
use tokio::sync::mpsc::channel;
use tokio::sync::mpsc::error::TryRecvError;
use tracing::info;

use crate::Strategy;
use crate::client::ProviderSession;
use crate::config::StrategyConfig;
use crate::connector::ExchangeUpdate;
use crate::exchanges::{spawn_exchange_connector, spawn_order_entry_service};
use crate::order_entry::OrderEntryKey;
use crate::order_manager::OrderManager;
use crate::position_manager::PositionManager;
use crate::server;
use layline::affinity::pin_current_thread;
use layline::gnosis::client::GnosisClient;
use layline::shared_memory::MarketDataReader;
use layline::types::{Exchange, Topic};

const NON_HOT_PATH_WORKER_THREADS: usize = 1;
const NON_HOT_PATH_THREAD_NAME: &str = "non-hot-path";
const UPDATE_QUEUE_CAPACITY: usize = 1024;

/// Runs a strategy's main loop on the calling thread.
///
/// The calling thread polls the shared-memory market data rings and consumes exchange updates from
/// the non-hot-path runtime. The strategy, `OrderManager` and `PositionManager` live on that thread.
pub fn run(config: &StrategyConfig, strategy: &mut impl Strategy) -> Result<()> {
    config.apply_affinity()?;
    // When affinity is configured, apply_affinity has already confined this process to the
    // housekeeping CPUs, so this runtime's worker and blocking threads inherit the non-hot-path
    // CPUs. The main thread is the hot poller.
    let non_hot_path_runtime = RuntimeBuilder::new_multi_thread()
        .worker_threads(NON_HOT_PATH_WORKER_THREADS)
        .thread_name(NON_HOT_PATH_THREAD_NAME)
        .enable_all()
        .build()
        .context("failed to start the non-hot-path runtime")?;
    server::spawn(
        non_hot_path_runtime.handle(),
        config.strategy_name.clone(),
        config.demo,
        config.http_port,
        crate::exchanges::connected_apis(),
    )?;

    let provider_session = ProviderSession::new(
        config.provider_address,
        config.strategy_name.clone(),
        config.demo,
        config.topics.iter().copied().collect(),
    )?;
    let subscriptions = non_hot_path_runtime.block_on(provider_session.subscribe())?;
    let subscription_count = subscriptions.len();
    info!("subscribed to {subscription_count} market data topics");
    let mut instrument_rules = provider_session.instrument_rules();
    let initial_instrument_rules = instrument_rules.borrow_and_update().clone();
    non_hot_path_runtime.spawn(provider_session.resubscribe_forever(subscriptions.clone()));
    let reader = MarketDataReader::open(&subscriptions)?;

    let (update_sender, mut update_receiver) = channel(UPDATE_QUEUE_CAPACITY);
    let mut position_manager = PositionManager::new();
    let gnosis_client = GnosisClient::new(&config.gnosis_client_config)
        .context("failed to create the Gnosis client")?;
    let (order_entry_background, order_entry_session_receiver) =
        spawn_order_entry_service(&non_hot_path_runtime, config.demo, &gnosis_client);
    let mut order_manager = OrderManager::new(
        order_entry_background,
        order_entry_session_receiver,
        initial_instrument_rules,
        &configured_order_entry_keys(&config.topics),
    );
    // These connectors are the private user data streams for PositionManager, not the order entry
    // connection created above.
    for exchange in configured_exchanges(&config.topics) {
        spawn_exchange_connector(
            &non_hot_path_runtime,
            exchange,
            config.demo,
            &gnosis_client,
            update_sender.clone(),
        );
    }
    // Only connector tasks keep sender clones; dropping the original closes the channel when every
    // connector has ended, instead of keeping it alive from the main thread.
    drop(update_sender);

    // TODO: when affinity is configured, apply_affinity only confines existing threads to
    // housekeeping; the poller is pinned here, after the non-hot-path runtime exists, so its
    // threads do not inherit the hot CPU. A combined API would need to preserve that ordering; not
    // the current priority.
    if let Some(cpu) = config.poller_cpu() {
        pin_current_thread(cpu)?;
    }
    info!("strategy execution framework running");
    loop {
        if instrument_rules.has_changed().unwrap_or(false) {
            order_manager.update_instrument_rules(instrument_rules.borrow_and_update().clone());
        }
        order_manager.poll_background();
        order_manager.poll_connections(Instant::now());
        match update_receiver.try_recv() {
            Ok(ExchangeUpdate::Order(update)) => order_manager.on_order_update(update),
            Ok(ExchangeUpdate::Position(update)) => position_manager.on_position_update(update),
            Err(TryRecvError::Empty | TryRecvError::Disconnected) => {}
        }
        reader.poll(&mut |data, received_at_nanoseconds| {
            strategy.on_market_data(
                &data,
                received_at_nanoseconds,
                &mut order_manager,
                &position_manager,
            );
        })?;
    }
}

/// Some exchanges use separate APIs for spot and perpetuals, so each instrument selects one
/// order entry connection.
fn configured_order_entry_keys(topics: &HashSet<Topic>) -> HashSet<OrderEntryKey> {
    topics
        .iter()
        .map(|topic| OrderEntryKey::of(topic.instrument))
        .collect()
}

/// Every exchange the strategy subscribes market data from gets one private connector.
fn configured_exchanges(topics: &HashSet<Topic>) -> BTreeSet<Exchange> {
    topics
        .iter()
        .map(|topic| topic.instrument.exchange)
        .collect()
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;
    use layline::testing::{test_instrument, test_topic};
    use layline::types::{Currency, Exchange, Instrument, MarketDataType, UnderlyingType};

    fn binance_btc_spot() -> Instrument {
        test_instrument(
            Exchange::Binance,
            Currency::Btc,
            Currency::Usdt,
            UnderlyingType::Spot,
        )
    }

    fn okx_eth_perpetual() -> Instrument {
        test_instrument(
            Exchange::Okx,
            Currency::Eth,
            Currency::Usdc,
            UnderlyingType::Perpetual,
        )
    }

    #[test]
    fn configured_topics_select_their_exchanges() {
        let btc = binance_btc_spot();
        let eth = okx_eth_perpetual();
        let topics = HashSet::from([
            test_topic(btc, MarketDataType::Bbo),
            test_topic(eth, MarketDataType::Bbo),
        ]);

        assert_eq!(
            BTreeSet::from([Exchange::Binance, Exchange::Okx]),
            configured_exchanges(&topics)
        );
    }
}
