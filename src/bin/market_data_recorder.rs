use std::collections::{BTreeMap, HashMap, HashSet};
use std::mem::take;
use std::num::NonZeroU64;
use std::panic::set_hook;
use std::path::{Path, PathBuf};
use std::process::exit;
use std::sync::Mutex;
use std::time::Duration;

use anyhow::{Result, ensure};
use clap::Parser;
use clickhouse::{Row, RowOwned, RowWrite};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use tokio::runtime::{Builder as RuntimeBuilder, Handle};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::time::{MissedTickBehavior, interval};
use tracing::{error, info, warn};
use tracing_appender::non_blocking::WorkerGuard;

use irminsul::{IrminsulClient, IrminsulConfig};
use layline::affinity::pin_current_thread;
use layline::backoff::exponential_backoff;
use layline::build::{GIT_COMMIT_HASH, build_profile};
use layline::celestia::client::{ReporterConfig, spawn_reporting};
use layline::logging::init_tracing;
use layline::provider_api::ConnectedApis;
use layline::secrets::read_secret_toml;
use layline::shared_memory::MarketDataReader;
use layline::time::NANOSECONDS_PER_SECOND;
use layline::types::{Instrument, Kline, MarketData, MarketDataType, OrderBook};
use strategy::Strategy;
use strategy::client::ProviderSession;
use strategy::config::StrategyConfig;
use strategy::kline_history::{KlineHistories, KlineHistoryClient};
use strategy::order_manager::OrderManager;
use strategy::position_manager::PositionManager;
use strategy::server;

const SUCCESS_EXIT_CODE: i32 = 0;
const FAILURE_EXIT_CODE: i32 = 1;
/// Everything but the hot path runs as tasks on this one thread: none of it is busy.
const BACKGROUND_WORKER_THREADS: usize = 1;
const BACKGROUND_THREAD_NAME: &str = "background";
/// Every completed live k line opens an order book window of this many seconds after its close.
const ORDER_BOOK_WINDOW_NANOSECONDS: u64 = 10 * NANOSECONDS_PER_SECOND;
const WRITE_INTERVAL: Duration = Duration::from_secs(1);
const INITIAL_RETRY_DELAY: Duration = Duration::from_millis(100);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(5);
const KLINES_TABLE: &str = "klines";
const ORDER_BOOKS_TABLE: &str = "order_books";
/// Ticks and steps are small decimals (Binance uses at most eight fractional digits); twelve
/// leaves room for other venues while keeping the integer part of `Decimal128(12)` large enough
/// for any price.
const DECIMAL_SCALE: u32 = 12;

/// Dropping the guard flushes buffered log lines; `exit` runs no destructors, so it is dropped by hand.
static LOG_GUARD: Mutex<Option<WorkerGuard>> = Mutex::new(None);

#[derive(Parser)]
#[command(
    about = "Records completed k lines and the order books of the ten seconds after each live k line close into ClickHouse"
)]
struct Arguments {
    /// TOML config shared by every strategy: strategy name, provider address, demo, topics and
    /// Celestia reporting.
    #[arg(long, default_value = "strategy.toml")]
    config: PathBuf,
    /// TOML file with the ClickHouse connection: url, database, user and password.
    #[arg(long)]
    irminsul_config: PathBuf,
}

fn main() {
    let arguments = Arguments::parse();
    *LOG_GUARD
        .lock()
        .expect("nothing panics while holding LOG_GUARD") = Some(init_tracing());
    exit_on_panic();
    let build_profile = build_profile();
    info!("{build_profile} build of commit {GIT_COMMIT_HASH}");
    if let Err(error) = run(&arguments.config, &arguments.irminsul_config) {
        // `{:?}` keeps the whole context chain.
        exit_with_error(&format!("fatal: {error:?}"));
    }
}

/// A panic anywhere, the hot path or a background task, stops the whole process: the hook runs
/// before tokio would only end the panicking task.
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

fn run(config_path: &Path, irminsul_config_path: &Path) -> Result<()> {
    let strategy_config = StrategyConfig::load(config_path)?;
    for topic in strategy_config.topics.iter() {
        ensure!(
            matches!(
                topic.market_data_type,
                MarketDataType::Kline | MarketDataType::OrderBook
            ),
            "{topic} is not recorded: market_data_recorder collects only K_LINE and ORDER_BOOK"
        );
    }
    let irminsul_config: IrminsulConfig = read_secret_toml(irminsul_config_path)?;
    irminsul_config.validate()?;
    let irminsul_config_path = irminsul_config_path.display();
    info!("loaded {irminsul_config_path}: {irminsul_config:#?}");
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
    let reporter_config = ReporterConfig::new(celestia_client_config, strategy_name.clone());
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
    // The recorder reports process metrics to Phanes in every build; the reporter stops the
    // process on SIGINT or SIGTERM after telling Phanes why.
    let (_, reporter) = spawn_reporting(
        background_runtime.handle(),
        reporter_config,
        reporting_interval,
    );
    background_runtime.spawn(async {
        reporter.await.expect("a panic exits through the hook");
        info!("shutting down");
        flush_logs_and_exit(SUCCESS_EXIT_CODE);
    });
    let row_sender = start_writer(
        background_runtime.handle(),
        IrminsulClient::new(&irminsul_config),
    );
    let kline_instruments: HashSet<Instrument> = topics
        .iter()
        .filter(|topic| topic.market_data_type == MarketDataType::Kline)
        .map(|topic| topic.instrument)
        .collect();
    let provider_session =
        ProviderSession::new(provider_address, strategy_name, demo, topics.into())?;
    let instrument_rules = provider_session.instrument_rules();
    let subscriptions = background_runtime.block_on(provider_session.subscribe())?;
    let instrument_count = instrument_rules.borrow().len();
    info!("received instrument rules for {instrument_count} instruments");
    background_runtime.spawn(provider_session.resubscribe_forever(subscriptions.clone()));
    // Open the reader before requesting history: this positions it before the history request, so
    // a bar that closes before the reader opens is still in the REST answer, and one that closes
    // afterwards is either in the ring or in both and gets deduplicated.
    let reader = MarketDataReader::open(&subscriptions)?;
    let (kline_history_sender, mut kline_history_receiver) = unbounded_channel::<KlineHistories>();
    if !kline_instruments.is_empty() {
        let kline_history_client = KlineHistoryClient::new(provider_address, demo)?;
        let kline_history_instrument_count = kline_instruments.len();
        info!("fetching k line history for {kline_history_instrument_count} instruments");
        background_runtime.spawn(async move {
            let histories = kline_history_client
                .fetch(&kline_instruments)
                .await
                .expect("fetching k line history is expected to succeed");
            let _ = kline_history_sender.send(histories);
        });
    }
    let mut recorder = Recorder::new(row_sender);
    let mut order_manager = OrderManager::default();
    let position_manager = PositionManager;
    if let Some(cpu) = poller_cpu {
        pin_current_thread(cpu)?;
    }
    loop {
        while let Ok(histories) = kline_history_receiver.try_recv() {
            recorder.on_kline_history(histories);
        }
        reader.poll(&mut |data, received_at_nanoseconds| {
            recorder.on_market_data(
                &data,
                received_at_nanoseconds,
                &mut order_manager,
                &position_manager,
            );
        })?;
    }
}

struct Recorder {
    rows: UnboundedSender<RecorderRow>,
    windows: HashMap<Instrument, OrderBookWindow>,
    kline_merge: KlineMerge,
}

#[derive(Clone, Copy)]
struct OrderBookWindow {
    start_nanoseconds: u64,
    end_nanoseconds: u64,
}

enum RecorderRow {
    Kline(KlineRow),
    OrderBook(OrderBookRow),
}

impl Recorder {
    fn new(rows: UnboundedSender<RecorderRow>) -> Self {
        Self {
            rows,
            windows: HashMap::new(),
            kline_merge: KlineMerge::default(),
        }
    }

    fn send(&self, row: RecorderRow) {
        if self.rows.send(row).is_err() {
            panic!("the database writer stopped");
        }
    }

    fn on_kline(&mut self, kline: &Kline) {
        if self.kline_merge.accept_live(kline) {
            self.send_kline(kline);
        }
        let start_nanoseconds = kline.close_time_nanoseconds.get();
        let end_nanoseconds = start_nanoseconds
            .checked_add(ORDER_BOOK_WINDOW_NANOSECONDS)
            .expect("the end of the order book window fits into a timestamp");
        self.windows.insert(
            kline.instrument,
            OrderBookWindow {
                start_nanoseconds,
                end_nanoseconds,
            },
        );
    }

    fn on_kline_history(&mut self, histories: KlineHistories) {
        let instrument_count = histories.len();
        let klines = self.kline_merge.finish_history(histories);
        let kline_count = klines.len();
        info!(
            "merged {kline_count} k lines for {instrument_count} instruments from history and buffered live data"
        );
        for kline in klines {
            self.send_kline(&kline);
        }
    }

    fn send_kline(&self, kline: &Kline) {
        self.send(RecorderRow::Kline(KlineRow::from_kline(kline)));
    }

    fn on_order_book(&mut self, order_book: &OrderBook) {
        // The REST snapshot that starts a spot book has no exchange time, and no window can use it.
        let Some(exchange_time_nanoseconds) = order_book.exchange_time_nanoseconds else {
            return;
        };
        // Almost every order book arrives outside the ten-second window.
        let Some(window) = self.windows.get(&order_book.instrument) else {
            return;
        };
        let exchange_time_nanoseconds = exchange_time_nanoseconds.get();
        if exchange_time_nanoseconds < window.start_nanoseconds {
            return;
        }
        if exchange_time_nanoseconds >= window.end_nanoseconds {
            self.windows.remove(&order_book.instrument);
            return;
        }
        self.send(RecorderRow::OrderBook(OrderBookRow::from_order_book(
            order_book,
            exchange_time_nanoseconds,
        )));
    }
}

#[derive(Default)]
struct KlineMerge {
    history_loaded: bool,
    buffered_live: HashMap<Instrument, BTreeMap<NonZeroU64, Kline>>,
}

impl KlineMerge {
    /// Whether this live bar should be written now. Until history arrives every live bar is held so
    /// history and live can be merged and deduplicated by open time. A live copy of a history bar
    /// that arrives after history is loaded is written again; the `klines` table's
    /// `ReplacingMergeTree` collapses rows that share an open time.
    fn accept_live(&mut self, kline: &Kline) -> bool {
        if !self.history_loaded {
            self.buffered_live
                .entry(kline.instrument)
                .or_default()
                .insert(kline.open_time_nanoseconds, *kline);
            return false;
        }
        true
    }

    fn finish_history(&mut self, histories: KlineHistories) -> Vec<Kline> {
        assert!(!self.history_loaded, "k line history is loaded once");
        let mut rows = Vec::new();
        for (instrument, result) in histories {
            let history = match result {
                Ok(history) => history,
                Err(reason) => {
                    warn!("failed to fetch k line history for {instrument}: {reason}");
                    Vec::new()
                }
            };
            let live = self.buffered_live.remove(&instrument).unwrap_or_default();
            rows.extend(Self::merge_history_and_live(history, live));
        }
        // An instrument absent from the response has no history; its buffered live bars still count.
        for (_, live) in self.buffered_live.drain() {
            rows.extend(live.into_values());
        }
        self.history_loaded = true;
        rows
    }

    fn merge_history_and_live(
        history: Vec<Kline>,
        live: BTreeMap<NonZeroU64, Kline>,
    ) -> Vec<Kline> {
        let mut merged: BTreeMap<NonZeroU64, Kline> = history
            .into_iter()
            .map(|kline| (kline.open_time_nanoseconds, kline))
            .collect();
        merged.extend(live);
        merged.into_values().collect()
    }
}

impl Strategy for Recorder {
    fn on_market_data(
        &mut self,
        data: &MarketData,
        _received_at_nanoseconds: NonZeroU64,
        _order_manager: &mut OrderManager,
        _position_manager: &PositionManager,
    ) {
        match data {
            MarketData::Kline(kline) => self.on_kline(kline),
            MarketData::OrderBook(order_book) => self.on_order_book(order_book),
            _ => {}
        }
    }
}

#[derive(Debug, Deserialize, Row, Serialize)]
struct KlineRow {
    exchange: String,
    base: String,
    quote: String,
    underlying_type: String,
    open_time: i64,
    close_time: i64,
    open_price: i128,
    high_price: i128,
    low_price: i128,
    close_price: i128,
    base_volume: i128,
    quote_volume: i128,
}

impl KlineRow {
    fn from_kline(kline: &Kline) -> Self {
        let Instrument {
            exchange,
            base,
            quote,
            underlying_type,
        } = kline.instrument;
        Self {
            exchange: exchange.to_string(),
            base: base.to_string(),
            quote: quote.to_string(),
            underlying_type: underlying_type.to_string(),
            open_time: nanoseconds_to_datetime64(kline.open_time_nanoseconds),
            close_time: nanoseconds_to_datetime64(kline.close_time_nanoseconds),
            open_price: decimal_to_i128(kline.open_price),
            high_price: decimal_to_i128(kline.high_price),
            low_price: decimal_to_i128(kline.low_price),
            close_price: decimal_to_i128(kline.close_price),
            base_volume: decimal_to_i128(kline.base_volume),
            quote_volume: decimal_to_i128(kline.quote_volume),
        }
    }
}

#[derive(Debug, Deserialize, Row, Serialize)]
struct OrderBookRow {
    exchange: String,
    base: String,
    quote: String,
    underlying_type: String,
    exchange_time: i64,
    sequence: u64,
    bid_prices: Vec<i128>,
    bid_sizes: Vec<i128>,
    ask_prices: Vec<i128>,
    ask_sizes: Vec<i128>,
}

impl OrderBookRow {
    fn from_order_book(order_book: &OrderBook, exchange_time_nanoseconds: u64) -> Self {
        let Instrument {
            exchange,
            base,
            quote,
            underlying_type,
        } = order_book.instrument;
        Self {
            exchange: exchange.to_string(),
            base: base.to_string(),
            quote: quote.to_string(),
            underlying_type: underlying_type.to_string(),
            exchange_time: i64::try_from(exchange_time_nanoseconds)
                .expect("a nanosecond timestamp fits into DateTime64"),
            sequence: order_book.sequence,
            bid_prices: order_book
                .bids()
                .iter()
                .map(|level| decimal_to_i128(level.price))
                .collect(),
            bid_sizes: order_book
                .bids()
                .iter()
                .map(|level| decimal_to_i128(level.size))
                .collect(),
            ask_prices: order_book
                .asks()
                .iter()
                .map(|level| decimal_to_i128(level.price))
                .collect(),
            ask_sizes: order_book
                .asks()
                .iter()
                .map(|level| decimal_to_i128(level.size))
                .collect(),
        }
    }
}

fn nanoseconds_to_datetime64(nanoseconds: NonZeroU64) -> i64 {
    i64::try_from(nanoseconds.get()).expect("a nanosecond timestamp fits into DateTime64")
}

fn decimal_to_i128(value: Decimal) -> i128 {
    let scale = value.scale();
    assert!(
        scale <= DECIMAL_SCALE,
        "decimal {value} has more than {DECIMAL_SCALE} fractional digits"
    );
    let factor = 10_i128.pow(DECIMAL_SCALE - scale);
    value
        .mantissa()
        .checked_mul(factor)
        .expect("the decimal fits into ClickHouse Decimal128(12)")
}

fn start_writer(runtime: &Handle, client: IrminsulClient) -> UnboundedSender<RecorderRow> {
    let (sender, receiver) = unbounded_channel();
    runtime.spawn(run_writer(receiver, client));
    sender
}

async fn run_writer(mut receiver: UnboundedReceiver<RecorderRow>, client: IrminsulClient) {
    let mut klines = Vec::new();
    let mut order_books = Vec::new();
    let mut ticker = interval(WRITE_INTERVAL);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    ticker.tick().await;
    loop {
        tokio::select! {
            maybe_row = receiver.recv() => match maybe_row {
                Some(RecorderRow::Kline(row)) => klines.push(row),
                Some(RecorderRow::OrderBook(row)) => order_books.push(row),
                None => break,
            },
            _ = ticker.tick() => flush(&client, &mut klines, &mut order_books).await,
        }
    }
    flush(&client, &mut klines, &mut order_books).await;
}

async fn flush(
    client: &IrminsulClient,
    klines: &mut Vec<KlineRow>,
    order_books: &mut Vec<OrderBookRow>,
) {
    if !klines.is_empty() {
        let rows = take(klines);
        insert_with_retry(client, KLINES_TABLE, &rows).await;
    }
    if !order_books.is_empty() {
        let rows = take(order_books);
        insert_with_retry(client, ORDER_BOOKS_TABLE, &rows).await;
    }
}

async fn insert_with_retry<T: RowOwned + RowWrite>(
    client: &IrminsulClient,
    table: &str,
    rows: &[T],
) {
    let mut failures = 0;
    loop {
        match client.insert(table, rows).await {
            Ok(()) => return,
            Err(_) => {
                failures += 1;
                let delay = exponential_backoff(failures, INITIAL_RETRY_DELAY, MAX_RETRY_DELAY);
                warn!("retrying insert into {table} in {delay:?}");
                tokio::time::sleep(delay).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use rust_decimal::dec;

    use super::*;
    use layline::testing::{test_instrument, test_kline, test_order_book};
    use layline::types::{Currency, Exchange, UnderlyingType};

    fn instrument() -> Instrument {
        test_instrument(
            Exchange::Binance,
            Currency::Btc,
            Currency::Usdt,
            UnderlyingType::Spot,
        )
    }

    fn timestamp(seconds: u64) -> NonZeroU64 {
        NonZeroU64::new(seconds * NANOSECONDS_PER_SECOND).expect("the timestamp is not zero")
    }

    fn live_kline(open_time: NonZeroU64) -> Kline {
        let mut kline = test_kline(instrument(), open_time);
        kline.exchange_time_nanoseconds = Some(kline.close_time_nanoseconds);
        kline
    }

    fn order_book(exchange_time: NonZeroU64) -> OrderBook {
        let mut order_book = test_order_book(instrument(), 1);
        order_book.exchange_time_nanoseconds = Some(exchange_time);
        order_book
    }

    #[test]
    fn decimals_are_stored_with_twelve_fractional_digits() {
        assert_eq!(1_230_000_000_000, decimal_to_i128(dec!(1.23)));
        assert_eq!(3_000_000_000_000, decimal_to_i128(dec!(3)));
    }

    #[test]
    fn kline_rows_contain_every_channel() {
        let kline = test_kline(instrument(), timestamp(1_800_000_000));
        let row = KlineRow::from_kline(&kline);
        assert_eq!("Binance", row.exchange);
        assert_eq!("BTC", row.base);
        assert_eq!("USDT", row.quote);
        assert_eq!("SPOT", row.underlying_type);
        assert_eq!(1_800_000_000_000_000_000, row.open_time);
        assert_eq!(1_800_000_300_000_000_000, row.close_time);
        assert_eq!(101_000_000_000_000, row.open_price);
        assert_eq!(102_000_000_000_000, row.high_price);
        assert_eq!(100_000_000_000_000, row.low_price);
        assert_eq!(101_500_000_000_000, row.close_price);
        assert_eq!(3_000_000_000_000, row.base_volume);
        assert_eq!(304_500_000_000_000, row.quote_volume);
    }

    #[test]
    fn order_book_rows_keep_the_ten_levels_of_each_side() {
        let order_book = test_order_book(instrument(), 7);
        let row = OrderBookRow::from_order_book(&order_book, 1_800_000_000_000_000_000);
        assert_eq!(1_800_000_000_000_000_000, row.exchange_time);
        assert_eq!(7, row.sequence);
        assert_eq!(10, row.bid_prices.len());
        assert_eq!(10, row.bid_sizes.len());
        assert_eq!(10, row.ask_prices.len());
        assert_eq!(10, row.ask_sizes.len());
        assert_eq!(101_400_000_000_000, row.bid_prices[0]);
        assert_eq!(4_000_000_000_000, row.bid_sizes[0]);
        assert_eq!(101_500_000_000_000, row.ask_prices[0]);
        assert_eq!(2_000_000_000_000, row.ask_sizes[0]);
    }

    #[test]
    fn order_books_are_kept_only_inside_the_ten_seconds_after_a_live_kline() {
        let (rows, mut receiver) = unbounded_channel();
        let mut recorder = Recorder::new(rows);
        recorder.on_kline_history(HashMap::from([(instrument(), Ok(Vec::new()))]));
        let close_time = timestamp(1_800_000_300);
        let kline = live_kline(timestamp(1_800_000_000));
        recorder.on_kline(&kline);
        assert!(matches!(receiver.try_recv(), Ok(RecorderRow::Kline(_))));
        recorder.on_order_book(&order_book(timestamp(1_799_999_999)));
        assert!(receiver.try_recv().is_err());
        recorder.on_order_book(&order_book(close_time));
        assert!(matches!(receiver.try_recv(), Ok(RecorderRow::OrderBook(_))));
        recorder.on_order_book(&order_book(timestamp(1_800_000_309)));
        assert!(matches!(receiver.try_recv(), Ok(RecorderRow::OrderBook(_))));
        recorder.on_order_book(&order_book(timestamp(1_800_000_310)));
        assert!(receiver.try_recv().is_err());
        recorder.on_order_book(&order_book(timestamp(1_800_000_305)));
        assert!(receiver.try_recv().is_err());
    }

    #[test]
    fn history_klines_are_recorded_without_opening_an_order_book_window() {
        let (rows, mut receiver) = unbounded_channel();
        let mut recorder = Recorder::new(rows);
        let kline = test_kline(instrument(), timestamp(1_800_000_000));
        recorder.on_kline_history(HashMap::from([(instrument(), Ok(vec![kline]))]));
        assert!(matches!(receiver.try_recv(), Ok(RecorderRow::Kline(_))));
        recorder.on_order_book(&order_book(timestamp(1_800_000_000)));
        assert!(receiver.try_recv().is_err());
    }

    fn recorded_kline_open_times(receiver: &mut UnboundedReceiver<RecorderRow>) -> Vec<i64> {
        let mut open_times = Vec::new();
        while let Ok(row) = receiver.try_recv() {
            if let RecorderRow::Kline(row) = row {
                open_times.push(row.open_time);
            }
        }
        open_times
    }

    #[test]
    fn history_and_buffered_live_klines_merge_without_duplicates() {
        let (rows, mut receiver) = unbounded_channel();
        let mut recorder = Recorder::new(rows);
        let history_old = test_kline(instrument(), timestamp(1_799_999_700));
        let history_duplicate = test_kline(instrument(), timestamp(1_800_000_000));
        recorder.on_kline(&live_kline(timestamp(1_800_000_000)));
        recorder.on_kline(&live_kline(timestamp(1_800_000_300)));
        assert!(recorded_kline_open_times(&mut receiver).is_empty());

        recorder.on_kline_history(HashMap::from([(
            instrument(),
            Ok(vec![history_old, history_duplicate]),
        )]));
        assert_eq!(
            vec![
                timestamp(1_799_999_700).get() as i64,
                timestamp(1_800_000_000).get() as i64,
                timestamp(1_800_000_300).get() as i64,
            ],
            recorded_kline_open_times(&mut receiver)
        );

        recorder.on_kline(&live_kline(timestamp(1_800_000_600)));
        assert_eq!(
            vec![timestamp(1_800_000_600).get() as i64],
            recorded_kline_open_times(&mut receiver)
        );
    }
}
