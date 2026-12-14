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

use dummy_strategy::client::ProviderSession;
use dummy_strategy::config::StrategyConfig;
use dummy_strategy::latency_bench::LatencyBench;
use dummy_strategy::strategy::Strategy;
use layline::build::{GIT_COMMIT_HASH, RELEASE_BUILD, build_profile};
use layline::celestia::client::{ReporterConfig, spawn_reporting};
use layline::logging::init_tracing;
use layline::process_metrics::{ProcessSample, run_process_monitor};
use layline::shared_memory::MarketDataReader;
use layline::shutdown::shutdown_signal;
use layline::types::{MarketData, Topic};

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
#[command(
    about = "Development stand-in strategy: reads the topics of its config and logs latency percentiles"
)]
struct Arguments {
    /// TOML config, chmod 600: strategy name, provider address, demo and topics.
    #[arg(long, default_value = "strategy.toml")]
    config: PathBuf,
    /// How long one latency window lasts; its report is printed when the window closes.
    #[arg(long, default_value_t = 60)]
    report_interval_seconds: u64,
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
    let report_interval = Duration::from_secs(arguments.report_interval_seconds);
    let data_print_mode = DataPrintMode::from_seconds(arguments.data_print_interval_seconds);
    if let Err(error) = run(&arguments.config, report_interval, data_print_mode) {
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

fn run(
    config_path: &Path,
    report_interval: Duration,
    data_print_mode: DataPrintMode,
) -> Result<()> {
    ensure!(
        !report_interval.is_zero(),
        "--report-interval-seconds must be greater than zero"
    );
    // Refuse before loading anything else: a release run exists to measure and report, and
    // printing would both distort the measurement and make the run a different kind of thing.
    ensure!(
        !RELEASE_BUILD || data_print_mode == DataPrintMode::Never,
        "a release build reports latency to Celestia, so it refuses to print market data; run a debug build to check the data"
    );
    let StrategyConfig {
        strategy_name,
        provider_address,
        demo,
        topics,
        process_metrics_interval_seconds,
        celestia_client_config,
    } = StrategyConfig::load(config_path)?;
    // Phanes' log names the process after the strategy.
    let reporter_config = ReporterConfig::new(celestia_client_config, strategy_name.clone());
    // The main thread polls the rings; the background runtime does everything else. It lives as
    // long as `run`, which returns only on a fatal error.
    let background = RuntimeBuilder::new_multi_thread()
        .worker_threads(BACKGROUND_WORKER_THREADS)
        .thread_name(BACKGROUND_THREAD_NAME)
        .enable_all()
        .build()?;
    let process_metrics_interval = Duration::from_secs(process_metrics_interval_seconds.get());
    // A release build is the measurement probe: it reports to Celestia, and the numbers it produces
    // are the ones compared across machines. A debug build reports nothing, because its numbers
    // must never reach the data being compared; it prints instead.
    let sample_sender_option = if RELEASE_BUILD {
        let (sample_sender, reporter) = spawn_reporting(
            background.handle(),
            reporter_config,
            process_metrics_interval,
            Some(report_interval),
        );
        // The reporter stops on SIGINT or SIGTERM after telling Phanes why; the strategy stops with
        // it, from here because the main thread never leaves the ring loop.
        background.spawn(async {
            reporter.await.expect("a panic exits through the hook");
            info!("shutting down");
            flush_logs_and_exit(SUCCESS_EXIT_CODE);
        });
        Some(sample_sender)
    } else {
        let process_sample_sender_option: Option<Sender<ProcessSample>> = None;
        background.spawn(run_process_monitor(
            process_metrics_interval,
            process_sample_sender_option,
        ));
        // Nothing else would stop a debug run, and a signal ending it must flush the log lines it
        // buffered until now.
        background.spawn(async {
            let signal = shutdown_signal().await;
            info!("received {signal}, shutting down");
            flush_logs_and_exit(SUCCESS_EXIT_CODE);
        });
        None
    };
    let provider_session =
        ProviderSession::new(provider_address, strategy_name, demo, topics.into())?;
    let instrument_rules = provider_session.instrument_rules();
    let subscriptions = background.block_on(provider_session.subscribe())?;
    let initial_instrument_count = instrument_rules.borrow().len();
    info!("received instrument rules for {initial_instrument_count} instruments");
    background.spawn(provider_session.resubscribe_forever(subscriptions.clone()));
    let mut strategy =
        LatencyBench::new(report_interval, background.handle(), sample_sender_option);
    let mut snapshots = DataSnapshots::new(background.handle(), data_print_mode);
    let reader = MarketDataReader::open(&subscriptions)?;
    loop {
        reader.poll(&mut |data, received_at_nanoseconds| {
            // The latency is recorded before the snapshot check, so neither the check nor the
            // handoff to the printer is measured.
            strategy.on_market_data(&data, received_at_nanoseconds);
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
            Arguments::try_parse_from(["dummy_strategy", "--data-print-interval-seconds", "-1"])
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
