use std::collections::{BTreeSet, HashSet};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use tokio::runtime::{Builder as RuntimeBuilder, Handle, Runtime};
use tokio::sync::mpsc::error::TryRecvError;
use tokio::sync::mpsc::{Sender, channel};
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
use layline::celestia::Sample;
use layline::celestia::client::{ReporterConfig, spawn_reporting};
use layline::gnosis::client::GnosisClient;
use layline::shared_memory::MarketDataReader;
use layline::types::{Exchange, Topic};

const NON_HOT_PATH_WORKER_THREADS: usize = 1;
const NON_HOT_PATH_THREAD_NAME: &str = "non-hot-path";
const UPDATE_QUEUE_CAPACITY: usize = 1024;

/// The background runtime and Celestia reporting owned by one strategy process.
///
/// Construct it before the strategy so the strategy can spawn its own tasks on the same runtime
/// and, if it reports latency samples, clone the sample sender. `run` then takes ownership.
pub struct StrategyNonHotPathRuntime {
    runtime: Runtime,
    sample_sender: Sender<Sample>,
}

impl StrategyNonHotPathRuntime {
    /// Applies the configured affinity, creates the non-hot-path runtime and starts process
    /// monitoring and the Celestia reporter. `shutdown` is called when the reporter stops.
    pub fn start(config: &StrategyConfig, shutdown: fn()) -> Result<Self> {
        config.apply_affinity()?;
        // When affinity is configured, apply_affinity has already confined this process to the
        // housekeeping CPUs, so this runtime's worker and blocking threads inherit the non-hot-path
        // CPUs. The main thread is the hot poller.
        let runtime = RuntimeBuilder::new_multi_thread()
            .worker_threads(NON_HOT_PATH_WORKER_THREADS)
            .thread_name(NON_HOT_PATH_THREAD_NAME)
            .enable_all()
            .build()
            .context("failed to start the non-hot-path runtime")?;
        let reporting_interval = Duration::from_secs(config.celestia_report_interval_seconds.get());
        let reporter_config = ReporterConfig::new(
            config.celestia_client_config.clone(),
            config.strategy_name.clone(),
        );
        let (sample_sender, reporter) =
            spawn_reporting(runtime.handle(), reporter_config, reporting_interval);
        runtime.spawn(async move {
            reporter
                .await
                .expect("the Celestia reporter panics only on a bug");
            info!("shutting down");
            shutdown();
        });
        Ok(Self {
            runtime,
            sample_sender,
        })
    }

    /// The handle the strategy uses for its own background tasks.
    pub fn handle(&self) -> Handle {
        self.runtime.handle().clone()
    }

    /// A sender for latency samples that goes through the framework's Celestia reporter.
    pub fn sample_sender(&self) -> Sender<Sample> {
        self.sample_sender.clone()
    }
}

/// Runs a strategy's main loop on the calling thread.
///
/// The strategy, `OrderManager` and `PositionManager` live on the calling thread. The runtime and
/// Celestia reporting are supplied by [`StrategyNonHotPathRuntime`].
pub fn run(
    config: &StrategyConfig,
    strategy: &mut impl Strategy,
    non_hot_path_runtime: StrategyNonHotPathRuntime,
) -> Result<()> {
    let StrategyNonHotPathRuntime {
        runtime,
        sample_sender: _,
    } = non_hot_path_runtime;
    server::spawn(
        runtime.handle(),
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
    let subscriptions = runtime.block_on(provider_session.subscribe())?;
    let subscription_count = subscriptions.len();
    info!("subscribed to {subscription_count} market data topics");
    let mut instrument_rules = provider_session.instrument_rules();
    let initial_instrument_rules = instrument_rules.borrow_and_update().clone();
    runtime.spawn(provider_session.resubscribe_forever(subscriptions.clone()));
    let reader = MarketDataReader::open(&subscriptions)?;

    let (update_sender, mut update_receiver) = channel(UPDATE_QUEUE_CAPACITY);
    let mut position_manager = PositionManager::new();
    let gnosis_client = GnosisClient::new(&config.gnosis_client_config)
        .context("failed to create the Gnosis client")?;
    let (order_entry_background, order_entry_session_receiver) =
        spawn_order_entry_service(&runtime, config.demo, &gnosis_client);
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
            &runtime,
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
