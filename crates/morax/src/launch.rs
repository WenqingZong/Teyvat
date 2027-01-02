//! Process lifecycle and bootstrap for read-only market data consumers (`run_consumer`) and
//! two-hot-core trading strategies (`run_trading`).

use std::collections::HashSet;
use std::panic::set_hook;
use std::process::exit;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result};
use tokio::runtime::{Builder as RuntimeBuilder, Handle, Runtime};
use tokio::sync::mpsc::Sender;
use tokio::sync::watch;
use tracing::{error, info};
use tracing_appender::non_blocking::WorkerGuard;

use crate::config::StrategyConfig;
use crate::exchanges::{
    ExecutionWorkerInit, connected_apis_for, order_rate_limiters, spawn_execution_worker,
};
use crate::market_data_provider_client::ProviderSession;
use crate::order_manager::OrderManager;
use crate::poller_hot_core::{ConsumerCore, TradingCore};
use crate::position_manager::PositionManager;
use crate::protocol::VenueMarketKey;
use crate::server;
use crate::spsc::{spsc_channel, spsc_channel_with_wakeup};
use crate::strategy_trait::{MarketDataConsumer, Strategy};
use layline::affinity::pin_current_thread;
use layline::celestia::Sample;
use layline::celestia::client::{ReporterConfig, spawn_reporting};
use layline::gnosis::client::GnosisClient;
use layline::provider_api::ConnectedApis;
use layline::shared_memory::MarketDataReader;
use layline::time::RealClock;
use layline::types::{Exchange, InstrumentRules, SpeedMode, Topic};

const NON_HOT_PATH_WORKER_THREADS: usize = 1;
const NON_HOT_PATH_THREAD_NAME: &str = "non-hot-path";
const ORDER_COMMAND_RING_CAPACITY: usize = 1024;
const EXECUTION_EVENT_RING_CAPACITY: usize = 2048;
const INSTRUMENT_RULES_RING_CAPACITY: usize = 8;
const PANIC_EXIT_CODE: i32 = 1;

static PROCESS_LOG_GUARD: Mutex<Option<WorkerGuard>> = Mutex::new(None);

/// Keeps the tracing `WorkerGuard` alive until `main` exits, and ensures a panic on any thread
/// flushes buffered log lines before terminating the whole process.
pub struct ProcessLogGuard;

impl Drop for ProcessLogGuard {
    fn drop(&mut self) {
        flush_process_logs();
    }
}

/// Installs a process-wide fatal panic hook that flushes `worker_guard` before exiting.
pub fn install_panic_hook(worker_guard: WorkerGuard) -> ProcessLogGuard {
    *PROCESS_LOG_GUARD
        .lock()
        .expect("nothing panics while holding PROCESS_LOG_GUARD") = Some(worker_guard);
    set_hook(Box::new(|panic_info| {
        error!("fatal panic: {panic_info}");
        flush_process_logs();
        exit(PANIC_EXIT_CODE);
    }));
    ProcessLogGuard
}

fn flush_process_logs() {
    if let Ok(mut guard_option) = PROCESS_LOG_GUARD.lock() {
        drop(guard_option.take());
    }
}

/// The housekeeping runtime (`non-hot-path`), Celestia reporting and cooperative shutdown signal
/// owned by one strategy or consumer process.
pub struct StrategyNonHotPathRuntime {
    runtime: Runtime,
    sample_sender: Sender<Sample>,
    shutdown_flag: Arc<AtomicBool>,
}

impl StrategyNonHotPathRuntime {
    /// Applies the configured housekeeping affinity, creates the `non-hot-path` runtime and starts
    /// process monitoring and the Celestia reporter. When SIGINT/SIGTERM stops the reporter,
    /// `shutdown_flag` is set so Core 1 exits its loop cleanly.
    pub fn start(config: &StrategyConfig) -> Result<Self> {
        config.validate_and_apply_housekeeping_affinity()?;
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
        let shutdown_flag = Arc::new(AtomicBool::new(false));
        let reporter_shutdown = Arc::clone(&shutdown_flag);
        let (sample_sender, reporter) =
            spawn_reporting(runtime.handle(), reporter_config, reporting_interval);
        runtime.spawn(async move {
            reporter
                .await
                .expect("the Celestia reporter panics only on a bug");
            info!("shutting down");
            reporter_shutdown.store(true, Ordering::Release);
        });
        Ok(Self {
            runtime,
            sample_sender,
            shutdown_flag,
        })
    }

    /// Handle for background tasks owned by the strategy or consumer (for example ClickHouse
    /// writers or latency window timers).
    pub fn handle(&self) -> Handle {
        self.runtime.handle().clone()
    }

    /// Sender for latency samples that goes through the framework's Celestia reporter.
    pub fn sample_sender(&self) -> Sender<Sample> {
        self.sample_sender.clone()
    }

    /// Cooperative shutdown flag flipped when the process receives SIGINT/SIGTERM.
    pub fn shutdown_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.shutdown_flag)
    }
}

/// Runs a read-only [`MarketDataConsumer`] (`latency_analyzer`, `market_data_recorder`) on the
/// calling thread (Hot Core 1).
///
/// Refuses configs carrying `[gnosis_client]` or `affinity.execution`, never claims exchange API
/// keys and opens zero private venue connections.
pub fn run_consumer(
    config: &StrategyConfig,
    consumer: &mut impl MarketDataConsumer,
    non_hot_path_runtime: StrategyNonHotPathRuntime,
) -> Result<()> {
    config.validate_for_read_only_consumer()?;
    let speed_mode = config.speed_mode();
    let StrategyNonHotPathRuntime {
        runtime,
        sample_sender: _,
        shutdown_flag,
    } = non_hot_path_runtime;

    server::spawn(
        runtime.handle(),
        config.strategy_name.clone(),
        config.demo,
        speed_mode,
        config.http_port,
        ConnectedApis::new(),
    )?;

    let (reader, _instrument_rules_watch) = subscribe_and_open_reader(config, &runtime)?;
    if let Some(cpu) = config.poller_cpu() {
        pin_current_thread(cpu)?;
    }
    info!("market data consumer running ({speed_mode} mode)");
    let mut core = ConsumerCore::new(reader, RealClock);
    core.run_until(consumer, &shutdown_flag, speed_mode)
}

/// Runs a trading [`Strategy`] across Core 1 (`poller`) and Core 2 (`execution`):
/// - In `high_speed` mode (`[affinity]` configured): both threads are pinned to dedicated CPUs and
///   busy-poll with zero system calls on Core 1;
/// - In `low_speed` mode (`[affinity]` omitted): Core 1 drains rings/queues and sleeps 10 ms when
///   idle, and Core 2 parks on `Notify` and `epoll`.
pub fn run_trading(
    config: &StrategyConfig,
    strategy: &mut impl Strategy,
    non_hot_path_runtime: StrategyNonHotPathRuntime,
) -> Result<()> {
    let gnosis_client_config = config.validate_for_trading()?;
    let speed_mode = config.speed_mode();
    let StrategyNonHotPathRuntime {
        runtime,
        sample_sender: _,
        shutdown_flag,
    } = non_hot_path_runtime;

    let exchanges = configured_exchanges(&config.topics);
    server::spawn(
        runtime.handle(),
        config.strategy_name.clone(),
        config.demo,
        speed_mode,
        config.http_port,
        connected_apis_for(&exchanges),
    )?;

    let (reader, mut instrument_rules_watch) = subscribe_and_open_reader(config, &runtime)?;
    let initial_instrument_rules = instrument_rules_watch.borrow_and_update().clone();
    let (mut rules_sender, rules_receiver) = spsc_channel(INSTRUMENT_RULES_RING_CAPACITY);
    let mut last_forwarded_rules = initial_instrument_rules.clone();
    runtime.spawn(async move {
        while instrument_rules_watch.changed().await.is_ok() {
            let updated_rules = instrument_rules_watch.borrow_and_update().clone();
            if updated_rules != last_forwarded_rules {
                last_forwarded_rules = updated_rules.clone();
                let _ = rules_sender.try_send(updated_rules);
            }
        }
    });

    let gnosis_client =
        GnosisClient::new(gnosis_client_config).context("failed to create the Gnosis client")?;
    let execution_cpu_option = config.execution_cpu();
    let (command_sender, command_receiver) = match speed_mode {
        SpeedMode::HighSpeed => spsc_channel(ORDER_COMMAND_RING_CAPACITY),
        SpeedMode::LowSpeed => spsc_channel_with_wakeup(ORDER_COMMAND_RING_CAPACITY),
    };
    let (event_sender, event_receiver) = spsc_channel(EXECUTION_EVENT_RING_CAPACITY);

    let markets = configured_markets(&config.topics);
    let rate_limiters = order_rate_limiters(&markets);
    let mut execution_worker = spawn_execution_worker(ExecutionWorkerInit {
        venue_market_keys: markets,
        demo: config.demo,
        speed_mode,
        execution_cpu_option,
        housekeeping_runtime: runtime.handle().clone(),
        key_provider: gnosis_client,
        command_receiver,
        event_sender,
    })?;

    let order_manager = OrderManager::new(command_sender, initial_instrument_rules, rate_limiters);
    let position_manager = PositionManager::new();
    let mut core = TradingCore::new(
        order_manager,
        position_manager,
        event_receiver,
        rules_receiver,
        reader,
        RealClock,
    );

    if let Some(cpu) = config.poller_cpu() {
        pin_current_thread(cpu)?;
    }
    info!("trading execution engine running ({speed_mode} mode)");
    let run_result = core.run_until(strategy, &shutdown_flag, speed_mode);
    execution_worker.shutdown_and_join();
    run_result
}

fn subscribe_and_open_reader(
    config: &StrategyConfig,
    runtime: &Runtime,
) -> Result<(MarketDataReader, watch::Receiver<InstrumentRules>)> {
    let speed_mode = config.speed_mode();
    let provider_session = ProviderSession::new(
        config.provider_address,
        config.strategy_name.clone(),
        config.demo,
        speed_mode,
        config.topics.iter().copied().collect(),
    )?;
    let subscriptions = runtime.block_on(provider_session.subscribe())?;
    let subscription_count = subscriptions.len();
    info!("subscribed to {subscription_count} market data topics");
    let reader = MarketDataReader::open(&subscriptions, speed_mode)?;
    let instrument_rules_receiver = provider_session.instrument_rules();
    runtime.spawn(provider_session.resubscribe_forever(subscriptions));
    Ok((reader, instrument_rules_receiver))
}

/// Each configured topic belongs to one `(Exchange, UnderlyingType)` execution market slice.
fn configured_markets(topics: &HashSet<Topic>) -> HashSet<VenueMarketKey> {
    topics
        .iter()
        .map(|topic| VenueMarketKey::of(topic.instrument))
        .collect()
}

/// Every exchange appearing in the configured topics.
fn configured_exchanges(topics: &HashSet<Topic>) -> HashSet<Exchange> {
    topics
        .iter()
        .map(|topic| topic.instrument.exchange)
        .collect()
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::{SocketAddr, TcpListener};
    use std::num::NonZeroU64;
    use std::path::PathBuf;
    use std::thread::spawn as spawn_thread;

    use tempfile::tempdir;

    use super::*;
    use crate::strategy_trait::ExecutionContext;
    use layline::provider_api::{
        InstrumentSubscription, SubscriptionRequest, SubscriptionResponse,
    };
    use layline::shared_memory::MarketDataWriter;
    use layline::testing::{test_bbo, test_instrument, test_topic, write_secret_file};
    use layline::types::{Currency, Instrument, MarketData, MarketDataType, UnderlyingType};

    fn okx_perp() -> Instrument {
        test_instrument(
            Exchange::Okx,
            Currency::Eth,
            Currency::Usdc,
            UnderlyingType::Perpetual,
        )
    }

    fn binance_spot() -> Instrument {
        test_instrument(
            Exchange::Binance,
            Currency::Btc,
            Currency::Usdt,
            UnderlyingType::Spot,
        )
    }

    fn free_port() -> u16 {
        TcpListener::bind("127.0.0.1:0")
            .expect("ephemeral port bind succeeds")
            .local_addr()
            .expect("local addr exists")
            .port()
    }

    fn spawn_fake_provider(ring_path: PathBuf) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind succeeds");
        let address = listener.local_addr().expect("local addr exists");
        spawn_thread(move || {
            let (mut stream, _) = listener.accept().expect("accept succeeds");
            let mut reader = BufReader::new(&stream);
            let mut content_length = 0usize;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).expect("line readable");
                if line.trim().is_empty() {
                    break;
                }
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    content_length = value.trim().parse().expect("numeric content-length");
                }
            }
            let mut body = vec![0u8; content_length];
            reader.read_exact(&mut body).expect("body readable");
            let request: SubscriptionRequest =
                serde_json::from_slice(&body).expect("valid subscription request");
            let mut results: HashMap<Instrument, InstrumentSubscription> = HashMap::new();
            for topic in request.topics {
                results
                    .entry(topic.instrument)
                    .or_insert_with(|| InstrumentSubscription {
                        instrument_rule_option: None,
                        results: HashMap::new(),
                    })
                    .results
                    .insert(topic.market_data_type, Ok(ring_path.clone()));
            }
            let payload =
                serde_json::to_string(&SubscriptionResponse { results }).expect("serializes");
            let length = payload.len();
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n{payload}"
            )
            .expect("response write succeeds");
        });
        address
    }

    #[test]
    fn configured_topics_select_their_exchanges_and_markets() {
        let btc = binance_spot();
        let eth = okx_perp();
        let topics = HashSet::from([
            test_topic(btc, MarketDataType::Bbo),
            test_topic(eth, MarketDataType::Bbo),
        ]);

        assert_eq!(
            HashSet::from([Exchange::Binance, Exchange::Okx]),
            configured_exchanges(&topics)
        );
        assert_eq!(
            HashSet::from([VenueMarketKey::of(btc), VenueMarketKey::of(eth)]),
            configured_markets(&topics)
        );
    }

    #[test]
    fn run_consumer_subscribes_reads_shared_memory_and_exits_cleanly() {
        let directory = tempdir().expect("tempdir");
        let strategy_name = "test_consumer".to_owned();
        let topic = test_topic(okx_perp(), MarketDataType::Bbo);
        let writer =
            MarketDataWriter::open(directory.path(), topic.ring_key(), SpeedMode::LowSpeed)
                .expect("a fresh temporary ring must accept its test writer");
        let ring_path = topic.ring_key().file_path(directory.path());
        let provider_address = spawn_fake_provider(ring_path);
        let http_port = free_port();

        let config_path = directory.path().join("consumer.toml");
        write_secret_file(
            &config_path,
            &format!(
                r#"
strategy_name = "{strategy_name}"
provider_address = "{provider_address}"
http_port = {http_port}
demo = true
celestia_report_interval_seconds = 10

[celestia_client]
url = "https://phanes.example"
client_celestia_private_key = "AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA="
phanes_celestia_public_key = "AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA="

[topics.OKX]
ETH-USDC-PERP = ["BBO"]
"#
            ),
        );
        let config = StrategyConfig::load(&config_path).expect("valid consumer config");
        let runtime = StrategyNonHotPathRuntime::start(&config).expect("runtime starts");
        let _handle = runtime.handle();
        let _sample_sender = runtime.sample_sender();
        let shutdown = runtime.shutdown_flag();

        struct OneShotConsumer {
            writer: MarketDataWriter,
            instrument: Instrument,
            received_sequences: Vec<u64>,
            shutdown: Arc<AtomicBool>,
        }

        impl MarketDataConsumer for OneShotConsumer {
            fn on_start(&mut self) {
                let message = MarketData::Bbo(test_bbo(self.instrument, 42));
                self.writer.publish(&message);
            }

            fn on_market_data(&mut self, data: &MarketData, _received_at_nanoseconds: NonZeroU64) {
                if let MarketData::Bbo(bbo) = data {
                    self.received_sequences.push(bbo.sequence);
                    self.shutdown.store(true, Ordering::Release);
                }
            }
        }

        let mut consumer = OneShotConsumer {
            writer,
            instrument: okx_perp(),
            received_sequences: Vec::new(),
            shutdown,
        };
        run_consumer(&config, &mut consumer, runtime).expect("run_consumer finishes cleanly");
        assert_eq!(vec![42], consumer.received_sequences);
    }

    #[test]
    fn run_trading_spawns_core_2_reads_shared_memory_and_joins_cleanly() {
        let directory = tempdir().expect("tempdir");
        let strategy_name = "test_trading".to_owned();
        let topic = test_topic(okx_perp(), MarketDataType::Bbo);
        let writer =
            MarketDataWriter::open(directory.path(), topic.ring_key(), SpeedMode::LowSpeed)
                .expect("a fresh temporary ring must accept its test writer");
        let ring_path = topic.ring_key().file_path(directory.path());
        let provider_address = spawn_fake_provider(ring_path);
        let http_port = free_port();

        let config_path = directory.path().join("trading.toml");
        write_secret_file(
            &config_path,
            &format!(
                r#"
strategy_name = "{strategy_name}"
provider_address = "{provider_address}"
http_port = {http_port}
demo = true
celestia_report_interval_seconds = 10

[gnosis_client]
url = "https://phanes.example"
client_gnosis_private_key = "AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA="
phanes_gnosis_public_key = "AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA="

[celestia_client]
url = "https://phanes.example"
client_celestia_private_key = "AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA="
phanes_celestia_public_key = "AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA="

[topics.OKX]
ETH-USDC-PERP = ["BBO"]
"#
            ),
        );
        let config = StrategyConfig::load(&config_path).expect("valid trading config");
        let runtime = StrategyNonHotPathRuntime::start(&config).expect("runtime starts");
        let shutdown = runtime.shutdown_flag();

        struct OneShotStrategy {
            writer: MarketDataWriter,
            instrument: Instrument,
            received_sequences: Vec<u64>,
            shutdown: Arc<AtomicBool>,
        }

        impl Strategy for OneShotStrategy {
            fn on_start(&mut self, _context: &mut ExecutionContext<'_>) {
                let message = MarketData::Bbo(test_bbo(self.instrument, 99));
                self.writer.publish(&message);
            }

            fn on_market_data(
                &mut self,
                data: &MarketData,
                _received_at_nanoseconds: NonZeroU64,
                _context: &mut ExecutionContext<'_>,
            ) {
                if let MarketData::Bbo(bbo) = data {
                    self.received_sequences.push(bbo.sequence);
                    self.shutdown.store(true, Ordering::Release);
                }
            }
        }

        let mut strategy = OneShotStrategy {
            writer,
            instrument: okx_perp(),
            received_sequences: Vec::new(),
            shutdown,
        };
        run_trading(&config, &mut strategy, runtime).expect("run_trading finishes cleanly");
        assert_eq!(vec![99], strategy.received_sequences);
    }
}
