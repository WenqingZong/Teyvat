use std::collections::HashMap;
use std::num::NonZeroU64;
use std::panic::set_hook;
use std::path::{Path, PathBuf};
use std::process::exit;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Result, ensure};
use clap::Parser;
use tokio::runtime::{Builder as RuntimeBuilder, Handle};
use tokio::sync::mpsc::{Receiver, Sender, channel};
use tracing::{error, info, warn};
use tracing_appender::non_blocking::WorkerGuard;

use crate::latency_bench::LatencyBench;
use layline::affinity::pin_current_thread;
use layline::build::{GIT_COMMIT_HASH, RELEASE_BUILD, build_profile};
use layline::celestia::client::{ReporterConfig, spawn_reporting};
use layline::logging::init_tracing;
use layline::process_metrics::{ProcessMetrics, run_process_monitor};
use layline::provider_api::ConnectedApis;
use layline::shared_memory::MarketDataReader;
use layline::shutdown::shutdown_signal;
use layline::types::{MarketData, Topic};
use strategy::Strategy;
use strategy::client::ProviderSession;
use strategy::config::StrategyConfig;
use strategy::order_manager::OrderManager;
use strategy::position_manager::PositionManager;
use strategy::server;

const SUCCESS_EXIT_CODE: i32 = 0;
const FAILURE_EXIT_CODE: i32 = 1;
/// Everything but the hot path runs as tasks on this one thread: none of it is busy.
const BACKGROUND_WORKER_THREADS: usize = 1;
const BACKGROUND_THREAD_NAME: &str = "background";
/// How many market data snapshots may wait for the printer; a burst beyond that is dropped and
/// counted, so a slow printer can never slow the polling thread.
const SNAPSHOT_QUEUE_CAPACITY: usize = 256;
/// A debug build prints one sample of each topic per minute, enough for a human to check the data;
/// a release build does not print at all.
const DEFAULT_DATA_PRINT_INTERVAL_SECONDS: i64 = if RELEASE_BUILD { -1 } else { 60 };

/// Dropping the guard flushes buffered log lines; `exit` runs no destructors, so it is dropped by hand.
static LOG_GUARD: Mutex<Option<WorkerGuard>> = Mutex::new(None);

/// How often the strategy prints the market data it receives, independently of the latency report.
/// Only a debug build may print: a release build is the measurement probe and refuses to start with
/// a mode other than `Never`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DataPrintMode {
    Never,
    EveryMessage,
    AtMost(Duration),
}

impl DataPrintMode {
    /// Negative means never, zero means every message, positive means at most once every that many
    /// seconds per topic.
    fn from_seconds(seconds: i64) -> Self {
        if seconds < 0 {
            Self::Never
        } else if seconds == 0 {
            Self::EveryMessage
        } else {
            Self::AtMost(Duration::from_secs(seconds as u64))
        }
    }
}

/// Hands each due message to the printer, a task on the background runtime, so the polling thread
/// only throttles and copies the message: formatting a whole `Debug` message is far too slow to do
/// between two ring reads. The copied `MarketData` is small and `Copy`, and only due messages pay
/// the copy, so a high-rate stream costs one timestamp comparison per message.
struct DataSnapshots {
    last_printed_at_nanoseconds: HashMap<Topic, NonZeroU64>,
    print_mode: DataPrintMode,
    /// Absent when nothing is printed: a release build spawns no printer task at all.
    printer_option: Option<SnapshotPrinter>,
}

struct SnapshotPrinter {
    sender: Sender<MarketData>,
    /// Snapshots the printer had no room for; the printer task reports and resets the count.
    dropped: Arc<AtomicU64>,
}

impl DataSnapshots {
    fn new(runtime: &Handle, print_mode: DataPrintMode) -> Self {
        let printer_option = (print_mode != DataPrintMode::Never).then(|| {
            let (sender, receiver) = channel(SNAPSHOT_QUEUE_CAPACITY);
            let dropped = Arc::new(AtomicU64::new(0));
            runtime.spawn(run_snapshot_printer(receiver, Arc::clone(&dropped)));
            SnapshotPrinter { sender, dropped }
        });
        Self {
            last_printed_at_nanoseconds: HashMap::new(),
            print_mode,
            printer_option,
        }
    }

    /// Prints the message if its topic is due, measured against the time the reader took it: this
    /// costs no extra clock read and happens after the latency of the message was recorded, so
    /// printing is never part of the measured latency.
    fn print_if_due(&mut self, data: MarketData, received_at_nanoseconds: NonZeroU64) {
        let Some(printer) = &self.printer_option else {
            return;
        };
        let topic = data.topic();
        match self.print_mode {
            DataPrintMode::Never => {}
            DataPrintMode::EveryMessage => printer.print(data),
            DataPrintMode::AtMost(interval) => {
                let last_printed_at_option = self.last_printed_at_nanoseconds.get(&topic).copied();
                if snapshot_is_due(last_printed_at_option, received_at_nanoseconds, interval) {
                    self.last_printed_at_nanoseconds
                        .insert(topic, received_at_nanoseconds);
                    printer.print(data);
                }
            }
        }
    }
}

impl SnapshotPrinter {
    fn print(&self, data: MarketData) {
        if self.sender.try_send(data).is_err() {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// Whether `interval` has passed since the topic was last printed. A wall clock that went backwards
/// makes nothing due until it catches up, rather than printing every message.
fn snapshot_is_due(
    last_printed_at_option: Option<NonZeroU64>,
    now_nanoseconds: NonZeroU64,
    interval: Duration,
) -> bool {
    let Some(last_printed_at) = last_printed_at_option else {
        return true;
    };
    u128::from(now_nanoseconds.get().saturating_sub(last_printed_at.get())) >= interval.as_nanos()
}

/// Prints what the polling thread handed over, and says how many snapshots had to be dropped, so a
/// missing line is never mistaken for a topic that stopped arriving.
async fn run_snapshot_printer(mut receiver: Receiver<MarketData>, dropped: Arc<AtomicU64>) {
    while let Some(data) = receiver.recv().await {
        let topic = data.topic();
        info!("{topic}: {data:?}");
        let dropped = dropped.swap(0, Ordering::Relaxed);
        if dropped > 0 {
            warn!("dropped {dropped} market data snapshots: the printer could not keep up");
        }
    }
}

#[derive(Parser)]
#[command(about = "Latency analyzer: reads the topics of its config and logs latency percentiles")]
struct Arguments {
    /// TOML config, chmod 600: strategy name, provider address, demo and topics.
    #[arg(long, default_value = "strategy.toml")]
    config: PathBuf,
    /// Debug builds only: print the received market data. Negative never, zero every message,
    /// positive at most once every that many seconds per topic. A release build reports latency to
    /// Celestia and refuses to start with anything but a negative value.
    #[arg(
        long,
        default_value_t = DEFAULT_DATA_PRINT_INTERVAL_SECONDS,
        allow_hyphen_values = true
    )]
    data_print_interval_seconds: i64,
}

fn main() {
    let arguments = Arguments::parse();
    *LOG_GUARD
        .lock()
        .expect("nothing panics while holding LOG_GUARD") = Some(init_tracing());
    exit_on_panic();
    let build_profile = build_profile();
    info!("{build_profile} build of commit {GIT_COMMIT_HASH}");
    let data_print_mode = DataPrintMode::from_seconds(arguments.data_print_interval_seconds);
    if let Err(error) = run(&arguments.config, data_print_mode) {
        // `{:?}` keeps the whole context chain.
        exit_with_error(&format!("fatal: {error:?}"));
    }
}

/// A panic anywhere, the hot path or a background task such as resubscribing, stops the whole
/// strategy: the hook runs before tokio would only end the panicking task.
fn exit_on_panic() {
    set_hook(Box::new(|panic_info| {
        exit_with_error(&format!("fatal panic: {panic_info}"))
    }));
}

fn exit_with_error(message: &str) -> ! {
    error!("{message}");
    flush_logs_and_exit(FAILURE_EXIT_CODE);
}

fn flush_logs_and_exit(code: i32) -> ! {
    if let Ok(mut log_guard_option) = LOG_GUARD.lock() {
        drop(log_guard_option.take());
    }
    exit(code);
}

fn run(config_path: &Path, data_print_mode: DataPrintMode) -> Result<()> {
    // Refuse before loading anything else: a release run exists to measure and report, and
    // printing would both distort the measurement and make the run a different kind of thing.
    ensure!(
        !RELEASE_BUILD || data_print_mode == DataPrintMode::Never,
        "a release build reports latency to Celestia, so it refuses to print market data; run a debug build to check the data"
    );
    let strategy_config = StrategyConfig::load(config_path)?;
    strategy_config.apply_affinity()?;
    let poller_cpu = strategy_config.poller_cpu();
    let StrategyConfig {
        strategy_name,
        provider_address,
        http_port,
        demo,
        topics,
        celestia_report_interval_seconds,
        celestia_client_config,
        gnosis_client_config: _,
        affinity: _,
    } = strategy_config;
    // Phanes' log names the process after the strategy.
    let reporter_config = ReporterConfig::new(celestia_client_config, strategy_name.clone());
    // The main thread polls the rings; the background runtime does everything else. It lives as
    // long as `run`, which returns only on a fatal error.
    let background_runtime = RuntimeBuilder::new_multi_thread()
        .worker_threads(BACKGROUND_WORKER_THREADS)
        .thread_name(BACKGROUND_THREAD_NAME)
        .enable_all()
        .build()?;
    server::spawn(
        background_runtime.handle(),
        strategy_name.clone(),
        demo,
        http_port,
        ConnectedApis::new(),
    )?;
    let reporting_interval = Duration::from_secs(celestia_report_interval_seconds.get());
    // A release build is the measurement probe: it reports to Celestia, and the numbers it produces
    // are the ones compared across machines. A debug build reports nothing, because its numbers
    // must never reach the data being compared; it prints instead.
    let sample_sender_option = if RELEASE_BUILD {
        let (sample_sender, reporter) = spawn_reporting(
            background_runtime.handle(),
            reporter_config,
            reporting_interval,
        );
        // The reporter stops on SIGINT or SIGTERM after telling Phanes why; the strategy stops with
        // it, from here because the main thread never leaves the ring loop.
        background_runtime.spawn(async {
            reporter.await.expect("a panic exits through the hook");
            info!("shutting down");
            flush_logs_and_exit(SUCCESS_EXIT_CODE);
        });
        Some(sample_sender)
    } else {
        let process_metrics_sender_option: Option<Sender<ProcessMetrics>> = None;
        background_runtime.spawn(run_process_monitor(
            reporting_interval,
            process_metrics_sender_option,
        ));
        // Nothing else would stop a debug run, and a signal ending it must flush the log lines it
        // buffered until now.
        background_runtime.spawn(async {
            let signal = shutdown_signal().await;
            info!("received {signal}, shutting down");
            flush_logs_and_exit(SUCCESS_EXIT_CODE);
        });
        None
    };
    let provider_session =
        ProviderSession::new(provider_address, strategy_name, demo, topics.into())?;
    let instrument_rules = provider_session.instrument_rules();
    let subscriptions = background_runtime.block_on(provider_session.subscribe())?;
    let initial_instrument_count = instrument_rules.borrow().len();
    info!("received instrument rules for {initial_instrument_count} instruments");
    background_runtime.spawn(provider_session.resubscribe_forever(subscriptions.clone()));
    let mut strategy = LatencyBench::new(
        reporting_interval,
        background_runtime.handle(),
        sample_sender_option,
    );
    let mut snapshots = DataSnapshots::new(background_runtime.handle(), data_print_mode);
    let reader = MarketDataReader::open(&subscriptions)?;
    let mut order_manager = OrderManager::default();
    let position_manager = PositionManager;
    if let Some(cpu) = poller_cpu {
        pin_current_thread(cpu)?;
    }
    loop {
        reader.poll(&mut |data, received_at_nanoseconds| {
            // The latency is recorded before the snapshot check, so neither the check nor the
            // handoff to the printer is measured.
            strategy.on_market_data(
                &data,
                received_at_nanoseconds,
                &mut order_manager,
                &position_manager,
            );
            snapshots.print_if_due(data, received_at_nanoseconds);
        })?;
        if strategy.flush_requested() {
            strategy.close_window();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use layline::testing::{test_bbo, test_instrument, test_topic};
    use layline::types::{Currency, Exchange, MarketDataType, UnderlyingType};

    fn now_nanoseconds() -> NonZeroU64 {
        NonZeroU64::new(1_800_000_000_000_000_000).expect("not zero")
    }

    #[test]
    fn a_negative_data_print_interval_is_parsed_as_a_value() {
        let arguments =
            Arguments::try_parse_from(["latency_analyzer", "--data-print-interval-seconds", "-1"])
                .expect("a negative print interval is a value, not a flag");
        assert_eq!(-1, arguments.data_print_interval_seconds);
    }

    #[test]
    fn data_print_modes_map_from_seconds() {
        assert_eq!(DataPrintMode::Never, DataPrintMode::from_seconds(-1));
        assert_eq!(DataPrintMode::EveryMessage, DataPrintMode::from_seconds(0));
        assert_eq!(
            DataPrintMode::AtMost(Duration::from_secs(60)),
            DataPrintMode::from_seconds(60)
        );
    }

    #[test]
    fn snapshots_are_limited_per_topic() {
        let interval = Duration::from_secs(60);
        let start = now_nanoseconds();
        let after = |seconds: u64| {
            NonZeroU64::new(start.get() + seconds * 1_000_000_000).expect("not zero")
        };
        assert!(snapshot_is_due(None, start, interval));
        assert!(!snapshot_is_due(Some(start), after(59), interval));
        assert!(snapshot_is_due(Some(start), after(60), interval));
        assert!(
            !snapshot_is_due(Some(after(1)), start, interval),
            "a clock that went backwards prints nothing until it catches up"
        );
    }

    #[tokio::test]
    async fn a_release_build_without_printing_spawns_no_printer() {
        let snapshots = DataSnapshots::new(&Handle::current(), DataPrintMode::Never);
        assert!(snapshots.printer_option.is_none());
    }

    #[tokio::test]
    async fn the_printer_prints_what_it_receives_and_stops_with_the_sender() {
        let (sender, receiver) = channel(SNAPSHOT_QUEUE_CAPACITY);
        let dropped = Arc::new(AtomicU64::new(0));
        let printer = tokio::spawn(run_snapshot_printer(receiver, Arc::clone(&dropped)));
        let topic = test_topic(
            test_instrument(
                Exchange::Binance,
                Currency::Btc,
                Currency::Usdt,
                UnderlyingType::Perpetual,
            ),
            MarketDataType::Bbo,
        );
        sender
            .send(MarketData::Bbo(test_bbo(topic.instrument, 1)))
            .await
            .expect("the printer takes the snapshot");
        drop(sender);
        printer.await.expect("the printer task does not panic");
    }
}

mod steal {
    //! The host's CPU steal time, read from `/proc/stat` so a latency report can say whether the
    //! hypervisor took the CPUs away or the code itself was slow.

    use std::fs::read_to_string;

    /// The aggregate `cpu` line of `/proc/stat`, in USER_HZ ticks: the time the hypervisor stole and
    /// the total time accounted for.
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    struct CpuTimes {
        stolen_ticks: u64,
        total_ticks: u64,
    }

    impl CpuTimes {
        /// The share of all CPUs' time stolen between `previous` and `self`, as a percentage.
        fn stolen_percent_since(self, previous: Self) -> f32 {
            let total_ticks = self
                .total_ticks
                .checked_sub(previous.total_ticks)
                .expect("the CPU time counters never go backwards");
            let stolen_ticks = self
                .stolen_ticks
                .checked_sub(previous.stolen_ticks)
                .expect("the CPU time counters never go backwards");
            // Two readings within the same 10 ms tick have no CPU time between them. A window is at
            // least a second long, so this only happens in tests; dividing would produce a NaN.
            if total_ticks == 0 {
                return 0.0;
            }
            stolen_ticks as f32 / total_ticks as f32 * 100.0
        }
    }

    /// Remembers the previous `/proc/stat` reading and turns the next one into the share of all CPUs'
    /// time stolen during the interval between them, the number `top` prints as `%st`.
    pub struct StealTime {
        previous: CpuTimes,
    }

    impl StealTime {
        /// Reads `/proc/stat` now; the first [`Self::take`] reports the share since this reading.
        pub fn new() -> Self {
            Self {
                previous: read_cpu_times(),
            }
        }

        /// The percentage of all CPUs' time stolen since the previous call (or [`Self::new`]).
        pub fn take(&mut self) -> f32 {
            let current = read_cpu_times();
            let previous = std::mem::replace(&mut self.previous, current);
            current.stolen_percent_since(previous)
        }
    }

    impl Default for StealTime {
        fn default() -> Self {
            Self::new()
        }
    }

    fn read_cpu_times() -> CpuTimes {
        let proc_stat = read_to_string("/proc/stat").expect("/proc/stat is readable on Linux");
        parse_cpu_times(&proc_stat)
    }

    /// The first line of `/proc/stat` is the aggregate `cpu` line: user, nice, system, idle, iowait,
    /// irq, softirq, steal, guest, guest_nice. `guest` is already included in `user`, so the total is
    /// the first eight fields; steal is the eighth.
    fn parse_cpu_times(proc_stat: &str) -> CpuTimes {
        let line = proc_stat
            .lines()
            .find(|line| line.starts_with("cpu "))
            .expect("/proc/stat has an aggregate cpu line");
        let fields: Vec<u64> = line
            .split_whitespace()
            .skip(1)
            .map(|field| {
                field
                    .parse()
                    .expect("the aggregate cpu line holds only numbers")
            })
            .collect();
        let accounted = fields
            .get(..8)
            .expect("/proc/stat reports the steal and guest fields");
        CpuTimes {
            stolen_ticks: accounted[7],
            total_ticks: accounted.iter().sum(),
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        /// A one-CPU `/proc/stat` with 500 of 1000 ticks stolen, followed by the other counters.
        const PROC_STAT: &str = "cpu  100 0 100 250 50 0 0 500 0 0
    cpu0 100 0 100 250 50 0 0 500 0 0
    intr 123 0 0 0
    ctxt 456
    ";

        #[test]
        fn the_cpu_line_is_parsed_without_guest_time() {
            assert_eq!(
                CpuTimes {
                    stolen_ticks: 500,
                    total_ticks: 1_000
                },
                parse_cpu_times(PROC_STAT)
            );
        }

        #[test]
        fn the_steal_share_is_the_difference_since_the_previous_reading() {
            let previous = CpuTimes {
                stolen_ticks: 100,
                total_ticks: 400,
            };
            let current = CpuTimes {
                stolen_ticks: 250,
                total_ticks: 1_400,
            };
            let percent = current.stolen_percent_since(previous);
            assert!((percent - 15.0).abs() < 0.001, "{percent}");
            assert_eq!(0.0, current.stolen_percent_since(current));
        }
    }
}

mod latency_bench {
    use std::collections::HashMap;
    use std::mem::take;
    use std::num::NonZeroU64;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use hdrhistogram::Histogram;
    use tokio::runtime::Handle;
    use tokio::sync::mpsc::{Sender, UnboundedReceiver, UnboundedSender, unbounded_channel};
    use tokio::task::JoinHandle;
    use tokio::time::{MissedTickBehavior, interval};
    use tracing::{info, warn};

    use crate::steal::StealTime;
    use layline::celestia::Sample;
    use layline::celestia::latency::{LatencyPercentiles, LatencyReport, Percentiles};
    use layline::time::get_current_timestamp_nanoseconds;
    use layline::types::{MarketData, RingKey};
    use strategy::Strategy;
    use strategy::order_manager::OrderManager;
    use strategy::position_manager::PositionManager;

    /// Three figures keep the relative error under 0.1 %, far below what a report needs. The count array
    /// grows with `2 * 10^figures`, so each extra figure multiplies the memory by ten: five figures cost
    /// 2 MiB per histogram before recording anything, three cost 200 KiB.
    const HISTOGRAM_SIGNIFICANT_FIGURES: u8 = 3;
    /// One nanosecond, because provider latencies are often below a microsecond and rounding them up to
    /// one would distort the percentiles the report exists to show.
    const HISTOGRAM_LOWEST_DISCERNIBLE_NANOSECONDS: u64 = 1;
    /// Ten seconds, comfortably above the worst sample seen on either host (1.09 s on oversold Osaka).
    /// A bounded histogram never resizes, so its count array keeps its size no matter what arrives: a
    /// stalled host cannot make the bench allocate more than that. Samples above the bound are clamped,
    /// so a reported max of exactly 10.00 s means "at least 10 s".
    const HISTOGRAM_HIGHEST_TRACKABLE_NANOSECONDS: u64 = 10_000_000_000;

    /// One window's samples of one ring, in nanoseconds.
    struct LatencySamples {
        provider_nanoseconds: Histogram<u64>,
        provider_wait_nanoseconds: Histogram<u64>,
        provider_decode_nanoseconds: Histogram<u64>,
        provider_parse_nanoseconds: Histogram<u64>,
        provider_queue_nanoseconds: Histogram<u64>,
        transport_nanoseconds: Histogram<u64>,
        strategy_parse_nanoseconds: Histogram<u64>,
        internal_nanoseconds: Histogram<u64>,
        /// Only BBO messages carry a venue time, so only their rings get this histogram.
        network_latency_nanoseconds: Option<NetworkLatencySamples>,
    }

    impl Default for LatencySamples {
        fn default() -> Self {
            Self {
                provider_nanoseconds: histogram(),
                provider_wait_nanoseconds: histogram(),
                provider_decode_nanoseconds: histogram(),
                provider_parse_nanoseconds: histogram(),
                provider_queue_nanoseconds: histogram(),
                transport_nanoseconds: histogram(),
                strategy_parse_nanoseconds: histogram(),
                internal_nanoseconds: histogram(),
                network_latency_nanoseconds: None,
            }
        }
    }

    /// One message's provider-side phases.
    struct ProviderLatencies {
        total_nanoseconds: u64,
        wait_nanoseconds: u64,
        decode_nanoseconds: u64,
        parse_nanoseconds: u64,
        queue_nanoseconds: u64,
    }

    impl LatencySamples {
        fn record(
            &mut self,
            provider: ProviderLatencies,
            transport_nanoseconds: u64,
            strategy_parse_nanoseconds: u64,
        ) {
            // A sample beyond the bound is clamped, not an error: measuring must never bring down the
            // process it measures.
            self.provider_nanoseconds
                .saturating_record(provider.total_nanoseconds);
            self.provider_wait_nanoseconds
                .saturating_record(provider.wait_nanoseconds);
            self.provider_decode_nanoseconds
                .saturating_record(provider.decode_nanoseconds);
            self.provider_parse_nanoseconds
                .saturating_record(provider.parse_nanoseconds);
            self.provider_queue_nanoseconds
                .saturating_record(provider.queue_nanoseconds);
            self.transport_nanoseconds
                .saturating_record(transport_nanoseconds);
            self.strategy_parse_nanoseconds
                .saturating_record(strategy_parse_nanoseconds);
            self.internal_nanoseconds.saturating_record(
                provider
                    .total_nanoseconds
                    .saturating_add(transport_nanoseconds)
                    .saturating_add(strategy_parse_nanoseconds),
            );
        }

        fn record_network_latency(&mut self, network_latency_nanoseconds: Option<u64>) {
            self.network_latency_nanoseconds
                .get_or_insert_with(NetworkLatencySamples::default)
                .record(network_latency_nanoseconds);
        }
    }

    /// Network latency is recorded only when the venue and this machine agree that the venue event came
    /// first. A negative difference means the clocks disagree, which makes every network number in the
    /// window untrustworthy: the samples are counted, not recorded, and the window reports no network
    /// percentiles.
    struct NetworkLatencySamples {
        negative_count: u64,
        positive_nanoseconds: Histogram<u64>,
    }

    impl Default for NetworkLatencySamples {
        fn default() -> Self {
            Self {
                negative_count: 0,
                positive_nanoseconds: histogram(),
            }
        }
    }

    #[derive(Debug, thiserror::Error, Eq, PartialEq)]
    enum NetworkLatencyError {
        #[error("a negative network latency was recorded")]
        NegativeLatencyRecorded,
    }

    impl NetworkLatencySamples {
        fn record(&mut self, network_latency_nanoseconds: Option<u64>) {
            let Some(network_latency_nanoseconds) = network_latency_nanoseconds else {
                self.negative_count += 1;
                return;
            };
            self.positive_nanoseconds
                .saturating_record(network_latency_nanoseconds);
        }

        fn negative_count(&self) -> u64 {
            self.negative_count
        }

        fn positive_sample_count(&self) -> u64 {
            self.positive_nanoseconds.len()
        }

        /// The caller must have at least one positive sample and no negative one; the report builder
        /// checks both before calling this.
        fn percentiles(&self) -> Result<Percentiles, NetworkLatencyError> {
            if self.negative_count > 0 {
                return Err(NetworkLatencyError::NegativeLatencyRecorded);
            }
            Ok(Percentiles {
                p50: self.positive_nanoseconds.value_at_quantile(0.5),
                p90: self.positive_nanoseconds.value_at_quantile(0.9),
                p99: self.positive_nanoseconds.value_at_quantile(0.99),
                p999: self.positive_nanoseconds.value_at_quantile(0.999),
                max: self.positive_nanoseconds.max(),
            })
        }
    }

    fn histogram() -> Histogram<u64> {
        Histogram::new_with_bounds(
            HISTOGRAM_LOWEST_DISCERNIBLE_NANOSECONDS,
            HISTOGRAM_HIGHEST_TRACKABLE_NANOSECONDS,
            HISTOGRAM_SIGNIFICANT_FIGURES,
        )
        .expect("the bounds and the figure count are valid")
    }

    /// One window's raw histograms, delivered to the reporter; the histograms are converted to plain
    /// numbers there, off the polling thread. This is not the Celestia payload: `LatencyReport` is.
    struct Record {
        window_start_nanoseconds: NonZeroU64,
        window_end_nanoseconds: NonZeroU64,
        steal_percent: f32,
        samples: HashMap<RingKey, LatencySamples>,
    }

    /// Records latencies per message and hands each window to the reporter, a task off the hot path
    /// that builds the report, prints it and sends it to Phanes; the reading thread only records, so
    /// measuring does not delay the messages measured. A timer closes the window even when no message
    /// arrives, so a quiet ring still produces a window rather than stretching the previous one.
    pub struct LatencyBench {
        window_start_nanoseconds: NonZeroU64,
        samples: HashMap<RingKey, LatencySamples>,
        steal: StealTime,
        records: UnboundedSender<Record>,
        flush_requested: Arc<AtomicBool>,
        window_timer: Option<JoinHandle<()>>,
    }

    impl LatencyBench {
        pub fn new(
            report_interval: Duration,
            runtime: &Handle,
            sample_sender_option: Option<Sender<Sample>>,
        ) -> Self {
            assert!(
                !report_interval.is_zero(),
                "the latency report interval must be greater than zero"
            );
            let (records, receiver) = unbounded_channel();
            runtime.spawn(run_reporter(receiver, sample_sender_option));
            let flush_requested = Arc::new(AtomicBool::new(false));
            let window_timer = runtime.spawn(run_window_timer(
                report_interval,
                Arc::clone(&flush_requested),
            ));
            Self {
                window_start_nanoseconds: get_current_timestamp_nanoseconds(),
                samples: HashMap::new(),
                steal: StealTime::new(),
                records,
                flush_requested,
                window_timer: Some(window_timer),
            }
        }

        /// Whether the window timer asked for a report; clears the request.
        pub fn flush_requested(&self) -> bool {
            self.flush_requested.swap(false, Ordering::Acquire)
        }

        /// Closes the current window and hands it to the reporter. The polling thread calls this after
        /// `flush_requested` returns true, so the window ends between two polls rather than inside one.
        pub fn close_window(&mut self) {
            let window_end_nanoseconds = get_current_timestamp_nanoseconds();
            if window_end_nanoseconds <= self.window_start_nanoseconds {
                panic!("the wall clock did not advance: the latency window cannot be closed");
            }
            let window_start_nanoseconds = self.window_start_nanoseconds;
            self.window_start_nanoseconds = window_end_nanoseconds;
            let record = Record {
                window_start_nanoseconds,
                window_end_nanoseconds,
                steal_percent: self.steal.take(),
                samples: take(&mut self.samples),
            };
            if self.records.send(record).is_err() {
                warn!("the latency reporter stopped; the window was dropped");
            }
        }

        fn record(&mut self, data: &MarketData, received_at_nanoseconds: NonZeroU64) {
            // K line history and an order book built only from a REST snapshot have no venue event
            // time; their receive time is the REST answer, not a live event, so their latency is
            // not comparable with live messages.
            let rest_backfill = match data {
                MarketData::Kline(kline) => kline.exchange_time_nanoseconds.is_none(),
                MarketData::OrderBook(order_book) => order_book.exchange_time_nanoseconds.is_none(),
                _ => false,
            };
            if rest_backfill {
                return;
            }
            let handled_at_nanoseconds = get_current_timestamp_nanoseconds();
            let latency_metric = data.latency_metric();
            let kernel_receive_time_nanoseconds =
                latency_metric.kernel_receive_time_nanoseconds.get();
            let user_space_receive_time_nanoseconds =
                latency_metric.user_space_receive_time_nanoseconds.get();
            let decode_start_time_nanoseconds = latency_metric.decode_start_time_nanoseconds.get();
            let tls_decoded_time_nanoseconds = latency_metric.tls_decoded_time_nanoseconds.get();
            let parsed_time_nanoseconds = latency_metric.parsed_time_nanoseconds.get();
            let write_time_nanoseconds = latency_metric.write_time_nanoseconds.get();
            let provider_latency_nanoseconds = write_time_nanoseconds
                .checked_sub(kernel_receive_time_nanoseconds)
                .expect("the provider writes a message after it receives it");
            let provider_wait_nanoseconds = user_space_receive_time_nanoseconds
                .checked_sub(kernel_receive_time_nanoseconds)
                .expect("the provider reads a message after the kernel receives it");
            let provider_decode_nanoseconds = tls_decoded_time_nanoseconds
                .checked_sub(decode_start_time_nanoseconds)
                .expect("the provider decodes a message after it starts decoding it");
            let provider_parse_nanoseconds = parsed_time_nanoseconds
                .checked_sub(tls_decoded_time_nanoseconds)
                .expect("the provider parses a message after it decodes it");
            let provider_publish_queue_nanoseconds = write_time_nanoseconds
                .checked_sub(parsed_time_nanoseconds)
                .expect("the provider writes a message after it parses it");
            let provider_queue_nanoseconds = decode_start_time_nanoseconds
                .checked_sub(user_space_receive_time_nanoseconds)
                .expect("the provider starts decoding after the socket read returns")
                .saturating_add(provider_publish_queue_nanoseconds);
            let transport_latency_nanoseconds = received_at_nanoseconds
                .get()
                .checked_sub(write_time_nanoseconds)
                .expect("the strategy receives a message after the provider writes it");
            // The reader stamps `received_at_nanoseconds` before it deserializes the ring payload, so
            // this span covers the strategy's parse and dispatch, not only the time after parsing.
            let strategy_parse_latency_nanoseconds = handled_at_nanoseconds
                .get()
                .checked_sub(received_at_nanoseconds.get())
                .expect("the strategy handles a message after it receives it");
            let samples = self.samples.entry(data.topic().ring_key()).or_default();
            samples.record(
                ProviderLatencies {
                    total_nanoseconds: provider_latency_nanoseconds,
                    wait_nanoseconds: provider_wait_nanoseconds,
                    decode_nanoseconds: provider_decode_nanoseconds,
                    parse_nanoseconds: provider_parse_nanoseconds,
                    queue_nanoseconds: provider_queue_nanoseconds,
                },
                transport_latency_nanoseconds,
                strategy_parse_latency_nanoseconds,
            );
            if let MarketData::Bbo(bbo) = data
                && let Some(exchange_time_nanoseconds) = bbo.exchange_time_nanoseconds
            {
                // Unlike the provider/transport spans above, a `None` here does not mean the local
                // clock went backwards: the venue's clock can simply be ahead of this machine's. That
                // still makes the window's network measurement untrustworthy, but it is an expected
                // environment problem rather than a broken local clock, so `record_network_latency`
                // counts it instead of panicking with `expect`.
                let network_latency_nanoseconds =
                    kernel_receive_time_nanoseconds.checked_sub(exchange_time_nanoseconds.get());
                samples.record_network_latency(network_latency_nanoseconds);
            }
        }

        #[cfg(test)]
        fn with_manual_window(records: UnboundedSender<Record>) -> Self {
            Self {
                window_start_nanoseconds: get_current_timestamp_nanoseconds(),
                samples: HashMap::new(),
                steal: StealTime::new(),
                records,
                flush_requested: Arc::new(AtomicBool::new(false)),
                window_timer: None,
            }
        }
    }

    impl Drop for LatencyBench {
        fn drop(&mut self) {
            if let Some(window_timer) = self.window_timer.take() {
                window_timer.abort();
            }
        }
    }

    impl Strategy for LatencyBench {
        fn on_market_data(
            &mut self,
            data: &MarketData,
            received_at_nanoseconds: NonZeroU64,
            _order_manager: &mut OrderManager,
            _position_manager: &PositionManager,
        ) {
            self.record(data, received_at_nanoseconds);
        }
    }

    #[cfg(test)]
    fn on_market_data(bench: &mut LatencyBench, data: &MarketData, now: NonZeroU64) {
        let mut order_manager = OrderManager::default();
        let position_manager = PositionManager;
        bench.on_market_data(data, now, &mut order_manager, &position_manager);
    }

    async fn run_window_timer(report_interval: Duration, flush_requested: Arc<AtomicBool>) {
        let mut ticker = interval(report_interval);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
        // The first tick is immediate; the first window must last a whole interval.
        ticker.tick().await;
        loop {
            ticker.tick().await;
            flush_requested.store(true, Ordering::Release);
        }
    }

    async fn run_reporter(
        mut records: UnboundedReceiver<Record>,
        sample_sender_option: Option<Sender<Sample>>,
    ) {
        while let Some(record) = records.recv().await {
            let report = build_report(record);
            for line in report.format_lines() {
                info!("{line}");
            }
            if let Some(sample_sender) = &sample_sender_option
                && sample_sender.send(Sample::Latency(report)).await.is_err()
            {
                warn!("the Celestia reporter stopped; the latency report was not sent");
            }
        }
    }

    fn build_report(record: Record) -> LatencyReport {
        let Record {
            window_start_nanoseconds,
            window_end_nanoseconds,
            steal_percent,
            samples,
        } = record;
        let latencies = samples
            .into_iter()
            .map(|(ring_key, samples)| {
                let sample_count = samples.provider_nanoseconds.len();
                // A negative count explains a missing network column, so Phanes and the database can
                // tell clock disagreement from a ring that never had a BBO exchange time.
                let negative_network_sample_count = samples
                    .network_latency_nanoseconds
                    .as_ref()
                    .map_or(0, NetworkLatencySamples::negative_count);
                let network = samples
                    .network_latency_nanoseconds
                    .as_ref()
                    .and_then(network_latency_percentiles);
                (
                    ring_key,
                    LatencyPercentiles {
                        sample_count,
                        provider: latency_percentiles(&samples.provider_nanoseconds),
                        provider_wait: latency_percentiles(&samples.provider_wait_nanoseconds),
                        provider_decode: latency_percentiles(&samples.provider_decode_nanoseconds),
                        provider_parse: latency_percentiles(&samples.provider_parse_nanoseconds),
                        provider_queue: latency_percentiles(&samples.provider_queue_nanoseconds),
                        transport: latency_percentiles(&samples.transport_nanoseconds),
                        internal: latency_percentiles(&samples.internal_nanoseconds),
                        strategy_parse: latency_percentiles(&samples.strategy_parse_nanoseconds),
                        network,
                        negative_network_sample_count,
                    },
                )
            })
            .collect();
        LatencyReport::new(
            window_start_nanoseconds,
            window_end_nanoseconds,
            steal_percent,
            latencies,
        )
    }

    fn latency_percentiles(samples_nanoseconds: &Histogram<u64>) -> Percentiles {
        Percentiles {
            p50: samples_nanoseconds.value_at_quantile(0.5),
            p90: samples_nanoseconds.value_at_quantile(0.9),
            p99: samples_nanoseconds.value_at_quantile(0.99),
            p999: samples_nanoseconds.value_at_quantile(0.999),
            max: samples_nanoseconds.max(),
        }
    }

    fn network_latency_percentiles(
        samples_nanoseconds: &NetworkLatencySamples,
    ) -> Option<Percentiles> {
        if samples_nanoseconds.positive_sample_count() == 0 {
            return None;
        }
        match samples_nanoseconds.percentiles() {
            Ok(percentiles) => Some(percentiles),
            Err(error) => {
                let negative_count = samples_nanoseconds.negative_count();
                warn!(
                    "dropping network latency percentiles: {error} ({negative_count} negative samples)"
                );
                None
            }
        }
    }

    #[cfg(test)]
    mod tests {
        use std::num::NonZeroU64;

        use rust_decimal::Decimal;

        use super::*;
        use layline::build::GIT_COMMIT_HASH;
        use layline::testing::{test_kline, test_order_book};
        use layline::types::{
            Bbo, Currency, Exchange, Instrument, LatencyMetric, MarketData, MarketDataType,
            OrderBook, Side, Topic, Trade, UnderlyingType,
        };

        /// The most a reported percentile may differ from the exact one.
        const PERCENTILE_RELATIVE_TOLERANCE: f64 = 0.001;
        /// The count array each histogram allocates once; `a_histogram_never_grows` fails if it changes.
        const HISTOGRAM_COUNTERS: usize = 25_600;

        fn instrument() -> Instrument {
            Instrument {
                exchange: Exchange::Binance,
                base: Currency::Btc,
                quote: Currency::Usdt,
                underlying_type: UnderlyingType::Spot,
            }
        }

        /// Written `transport_nanoseconds` before `received_at_nanoseconds`, after `provider_nanoseconds` in the provider.
        fn latency_metric(
            received_at_nanoseconds: u64,
            provider_nanoseconds: u64,
            transport_nanoseconds: u64,
        ) -> LatencyMetric {
            let write_nanoseconds = received_at_nanoseconds - transport_nanoseconds;
            let receive_nanoseconds = write_nanoseconds - provider_nanoseconds;
            let mut latency_metric =
                LatencyMetric::new(NonZeroU64::new(receive_nanoseconds).expect("not zero"));
            latency_metric.record_write(NonZeroU64::new(write_nanoseconds).expect("not zero"));
            latency_metric
        }

        fn bbo(
            latency_metric: LatencyMetric,
            exchange_time_nanoseconds: Option<NonZeroU64>,
        ) -> MarketData {
            MarketData::Bbo(Bbo {
                instrument: instrument(),
                exchange_time_nanoseconds,
                latency_metric,
                ask_price: Decimal::ONE,
                ask_size: Decimal::ONE,
                bid_price: Decimal::ONE,
                bid_size: Decimal::ONE,
                sequence: 1,
            })
        }

        fn trade(
            latency_metric: LatencyMetric,
            exchange_time_nanoseconds: Option<NonZeroU64>,
        ) -> MarketData {
            MarketData::Trade(Trade {
                instrument: instrument(),
                exchange_time_nanoseconds,
                latency_metric,
                price: Decimal::ONE,
                size: Decimal::ONE,
                taker_side: Side::Buy,
                sequence: 2,
            })
        }

        fn order_book(latency_metric: LatencyMetric) -> MarketData {
            MarketData::OrderBook(OrderBook {
                latency_metric,
                exchange_time_nanoseconds: Some(NonZeroU64::MIN),
                ..test_order_book(instrument(), 3)
            })
        }

        fn ring_key(market_data_type: MarketDataType) -> RingKey {
            Topic {
                instrument: instrument(),
                market_data_type,
            }
            .ring_key()
        }

        fn now_nanoseconds() -> NonZeroU64 {
            get_current_timestamp_nanoseconds()
        }

        fn histogram_from(values: impl IntoIterator<Item = u64>) -> Histogram<u64> {
            let mut histogram = histogram();
            for value in values {
                histogram.saturating_record(value);
            }
            histogram
        }

        fn assert_relative(actual: u64, expected: f64) {
            let actual = actual as f64;
            let tolerance = PERCENTILE_RELATIVE_TOLERANCE;
            assert!(
                (actual - expected).abs() / expected <= tolerance,
                "{actual} is not within {tolerance} of {expected}"
            );
        }

        fn close_and_receive(
            bench: &mut LatencyBench,
            receiver: &mut UnboundedReceiver<Record>,
        ) -> LatencyReport {
            bench.close_window();
            let record = receiver.try_recv().expect("a record is expected");
            build_report(record)
        }

        #[test]
        fn percentiles_are_hdr_quantiles_in_nanoseconds() {
            let samples = histogram_from((1..=1000).rev().map(|value| value * 1_000));
            let percentiles = latency_percentiles(&samples);
            assert_relative(percentiles.p50, 500_000.0);
            assert_relative(percentiles.p90, 900_000.0);
            assert_relative(percentiles.p99, 990_000.0);
            assert_relative(percentiles.p999, 999_000.0);
            assert_relative(percentiles.max, 1_000_000.0);

            let single = latency_percentiles(&histogram_from([1_500]));
            assert_eq!(1_500, single.p50);
            assert_eq!(1_500, single.max);
        }

        #[test]
        fn internal_is_provider_plus_transport_plus_strategy_parse() {
            let mut samples = LatencySamples::default();
            samples.record(
                ProviderLatencies {
                    total_nanoseconds: 1_000,
                    wait_nanoseconds: 0,
                    decode_nanoseconds: 0,
                    parse_nanoseconds: 0,
                    queue_nanoseconds: 1_000,
                },
                2_000,
                3_000,
            );
            assert_relative(
                latency_percentiles(&samples.internal_nanoseconds).p50,
                6_000.0,
            );
        }

        #[test]
        fn provider_phases_split_the_provider_span() {
            let (reports, mut receiver) = unbounded_channel();
            let mut bench = LatencyBench::with_manual_window(reports);
            let now = NonZeroU64::new(5_500).expect("not zero");
            let mut metric = LatencyMetric::new(NonZeroU64::new(1_000).expect("not zero"));
            metric.record_user_space_receive(NonZeroU64::new(2_000).expect("not zero"));
            metric.record_decode_start(NonZeroU64::new(2_500).expect("not zero"));
            metric.record_tls_decoded(NonZeroU64::new(3_000).expect("not zero"));
            metric.record_parsed(NonZeroU64::new(4_000).expect("not zero"));
            metric.record_write(NonZeroU64::new(5_000).expect("not zero"));
            on_market_data(&mut bench, &bbo(metric, None), now);

            let report = close_and_receive(&mut bench, &mut receiver);
            let bbo_report = report
                .latencies
                .get(&ring_key(MarketDataType::Bbo))
                .expect("the BBO ring is present");
            assert_relative(bbo_report.provider.p50, 4_000.0);
            assert_relative(bbo_report.provider_wait.p50, 1_000.0);
            assert_relative(bbo_report.provider_decode.p50, 500.0);
            assert_relative(bbo_report.provider_parse.p50, 1_000.0);
            assert_relative(bbo_report.provider_queue.p50, 1_500.0);
            assert_relative(bbo_report.transport.p50, 500.0);
        }

        #[test]
        fn a_histogram_never_grows() {
            assert_eq!(HISTOGRAM_COUNTERS, histogram().distinct_values());
            // A sample far beyond the bound is clamped instead of resizing the histogram, so a stalled
            // host costs no memory.
            let mut samples = histogram();
            samples.saturating_record(HISTOGRAM_HIGHEST_TRACKABLE_NANOSECONDS * 10);
            assert_eq!(HISTOGRAM_COUNTERS, samples.distinct_values());
        }

        #[test]
        fn a_clamped_sample_is_reported_as_the_bound() {
            let mut samples = histogram();
            samples.saturating_record(HISTOGRAM_HIGHEST_TRACKABLE_NANOSECONDS * 100);
            assert_relative(percentiles_max(&samples), 10_000_000_000.0);
        }

        fn percentiles_max(samples: &Histogram<u64>) -> u64 {
            latency_percentiles(samples).max
        }

        #[test]
        fn each_window_is_reported_per_ring_and_sorted() {
            let (reports, mut receiver) = unbounded_channel();
            let mut bench = LatencyBench::with_manual_window(reports);
            let now = now_nanoseconds();
            on_market_data(
                &mut bench,
                &bbo(latency_metric(now.get(), 2_000, 5_000), None),
                now,
            );
            on_market_data(
                &mut bench,
                &trade(latency_metric(now.get(), 1_000, 3_000), None),
                now,
            );
            on_market_data(
                &mut bench,
                &order_book(latency_metric(now.get(), 1_000, 2_000)),
                now,
            );
            let report = close_and_receive(&mut bench, &mut receiver);
            assert_eq!(3, report.latencies.len());
            assert_eq!(GIT_COMMIT_HASH, report.commit_hash);

            let lines = report.format_lines();
            assert_eq!(4, lines.len(), "{lines:#?}");
            assert!(lines[0].contains("commit "), "{}", lines[0]);
            assert!(
                lines[1].starts_with("Binance/SPOT/BBO n=1 | provider 2.00/"),
                "{}",
                lines[1]
            );
            assert!(lines[1].contains("| transport 5.00/"), "{}", lines[1]);
            assert!(
                lines[2].starts_with("Binance/SPOT/ORDER_BOOK n=1 | provider 1.00/"),
                "{}",
                lines[2]
            );
            assert!(
                lines[3].starts_with("Binance/SPOT/TRADE n=1 | provider 1.00/"),
                "{}",
                lines[3]
            );
        }

        #[test]
        fn a_window_without_samples_reports_no_rings() {
            let (reports, mut receiver) = unbounded_channel();
            let mut bench = LatencyBench::with_manual_window(reports);
            let report = close_and_receive(&mut bench, &mut receiver);
            assert!(report.latencies.is_empty());
            let lines = report.format_lines();
            assert_eq!("no samples", lines.last().expect("the header is there"));
        }

        #[test]
        fn kline_history_is_skipped_but_live_klines_are_measured() {
            let (reports, mut receiver) = unbounded_channel();
            let mut bench = LatencyBench::with_manual_window(reports);
            let now = now_nanoseconds();
            let history = MarketData::Kline(test_kline(
                instrument(),
                NonZeroU64::new(1_796_203_200_000_000_000).expect("not zero"),
            ));
            on_market_data(&mut bench, &history, now);

            let mut live_kline = test_kline(
                instrument(),
                NonZeroU64::new(1_796_203_400_000_000_000).expect("not zero"),
            );
            live_kline.exchange_time_nanoseconds = Some(now);
            live_kline.latency_metric = latency_metric(now.get(), 1_000, 2_000);
            on_market_data(&mut bench, &MarketData::Kline(live_kline), now);

            let report = close_and_receive(&mut bench, &mut receiver);
            assert_eq!(1, report.latencies.len());
            assert_eq!(
                1,
                report
                    .latencies
                    .get(&history.topic().ring_key())
                    .expect("the live K line created the ring")
                    .sample_count
            );
        }

        #[test]
        fn snapshot_only_order_books_are_skipped_but_live_order_books_are_measured() {
            let (reports, mut receiver) = unbounded_channel();
            let mut bench = LatencyBench::with_manual_window(reports);
            let now = now_nanoseconds();
            let mut snapshot_only = test_order_book(instrument(), 3);
            snapshot_only.latency_metric = latency_metric(now.get(), 1_000, 2_000);
            on_market_data(&mut bench, &MarketData::OrderBook(snapshot_only), now);

            on_market_data(
                &mut bench,
                &order_book(latency_metric(now.get(), 1_000, 2_000)),
                now,
            );

            let report = close_and_receive(&mut bench, &mut receiver);
            assert_eq!(1, report.latencies.len());
            assert_eq!(
                1,
                report
                    .latencies
                    .get(&ring_key(MarketDataType::OrderBook))
                    .expect("the live order book created the ring")
                    .sample_count
            );
        }

        #[test]
        fn network_latency_is_recorded_for_bbo_and_omitted_for_other_types() {
            let (records, mut receiver) = unbounded_channel();
            let mut bench = LatencyBench::with_manual_window(records);
            let now = now_nanoseconds();
            let metric = latency_metric(now.get(), 1_000, 2_000);
            let receive_time = metric.kernel_receive_time_nanoseconds.get();
            let exchange_time = NonZeroU64::new(receive_time - 5_000).expect("not zero");
            on_market_data(&mut bench, &bbo(metric, Some(exchange_time)), now);
            // A trade's venue time exists too, but the network metric is BBO-only.
            on_market_data(&mut bench, &trade(metric, Some(exchange_time)), now);

            let report = close_and_receive(&mut bench, &mut receiver);
            let bbo_report = report
                .latencies
                .get(&ring_key(MarketDataType::Bbo))
                .expect("the BBO ring is present");
            let network = bbo_report
                .network
                .as_ref()
                .expect("BBO has a network latency");
            assert_relative(network.p50, 5_000.0);
            assert_relative(network.max, 5_000.0);
            let trade_report = report
                .latencies
                .get(&ring_key(MarketDataType::Trade))
                .expect("the trade ring is present");
            assert!(trade_report.network.is_none());
        }

        #[test]
        fn a_negative_network_latency_drops_the_network_percentiles() {
            let (records, mut receiver) = unbounded_channel();
            let mut bench = LatencyBench::with_manual_window(records);
            let now = now_nanoseconds();
            let metric = latency_metric(now.get(), 1_000, 2_000);
            let receive_time = metric.kernel_receive_time_nanoseconds.get();
            // The venue event is later than the local receive time: the clocks disagree.
            let exchange_time = NonZeroU64::new(receive_time + 5_000).expect("not zero");
            on_market_data(&mut bench, &bbo(metric, Some(exchange_time)), now);

            let report = close_and_receive(&mut bench, &mut receiver);
            let bbo_report = report
                .latencies
                .get(&ring_key(MarketDataType::Bbo))
                .expect("the BBO ring is present");
            assert!(bbo_report.network.is_none());
            assert_eq!(1, bbo_report.negative_network_sample_count);
        }

        #[test]
        fn a_negative_network_latency_is_only_counted() {
            let mut samples = NetworkLatencySamples::default();
            samples.record(None);
            assert_eq!(1, samples.negative_count());
            assert_eq!(0, samples.positive_sample_count());
            assert_eq!(
                Err(NetworkLatencyError::NegativeLatencyRecorded),
                samples.percentiles()
            );
        }

        /// A provider that writes before it receives means the wall clock went backwards, which is a
        /// broken machine, not a sample to skip.
        #[test]
        #[should_panic(expected = "the provider writes a message after it receives it")]
        fn a_backwards_provider_clock_panics() {
            let (reports, _receiver) = unbounded_channel();
            let mut bench = LatencyBench::with_manual_window(reports);
            let now = now_nanoseconds();
            let mut backwards_metric =
                LatencyMetric::new(NonZeroU64::new(2_000).expect("not zero"));
            // Bypass the record methods to exercise the analyzer's defensive check.
            backwards_metric.write_time_nanoseconds = NonZeroU64::new(1_000).expect("not zero");
            on_market_data(&mut bench, &bbo(backwards_metric, None), now);
        }

        #[test]
        fn a_stopped_reporter_does_not_panic() {
            let (reports, receiver) = unbounded_channel();
            drop(receiver);
            let mut bench = LatencyBench::with_manual_window(reports);
            let now = now_nanoseconds();
            on_market_data(
                &mut bench,
                &bbo(latency_metric(now.get(), 1_000, 2_000), None),
                now,
            );
            bench.close_window();
        }

        #[tokio::test]
        async fn reporter_runs_until_the_bench_is_dropped() {
            let bench = LatencyBench::new(Duration::from_secs(60), &Handle::current(), None);
            drop(bench);
        }

        #[tokio::test]
        async fn window_timer_requests_a_flush() {
            let bench = LatencyBench::new(Duration::from_millis(10), &Handle::current(), None);
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert!(bench.flush_requested());
        }
    }
}
