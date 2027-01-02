//! Records completed K lines and order books after each K-line close into ClickHouse.
//!
//! It is a read-only market data consumer: it subscribes to `K_LINE` and `ORDER_BOOK` topics on
//! the provider, reads them from shared memory, and writes the selected rows to ClickHouse. It
//! does not hold trading credentials or open private exchange connections.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::mem::take;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use anyhow::{Result, ensure};
use clap::Parser;
use clickhouse::{Row, RowOwned, RowWrite};
use serde::{Deserialize, Serialize};
use tokio::runtime::Handle;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::time::{MissedTickBehavior, interval};
use tracing::{error, info, warn};

use irminsul::{IrminsulClient, IrminsulConfig};
use leyline::backoff::exponential_backoff;
use leyline::build::{GIT_COMMIT_HASH, build_profile};
use leyline::logging::init_tracing;
use leyline::secrets::read_secret_toml;
use leyline::time::NANOSECONDS_PER_SECOND;
use leyline::types::{
    FIXED_DECIMAL_SCALE_EXPONENT, FixedDecimal, Instrument, Kline, MarketData, MarketDataType,
    OrderBook,
};
use morax::MarketDataConsumer;
use morax::config::StrategyConfig;
use morax::kline_history::{KlineHistories, KlineHistoryClient};
use morax::launch::{self, StrategyNonHotPathRuntime, install_panic_hook};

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

fn main() -> ExitCode {
    let arguments = Arguments::parse();
    let _log_guard = install_panic_hook(init_tracing());
    let build_profile = build_profile();
    info!("{build_profile} build of commit {GIT_COMMIT_HASH}");
    if let Err(error) = run(&arguments.config, &arguments.irminsul_config) {
        // `{:?}` keeps the whole context chain.
        error!("fatal: {error:?}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

fn run(config_path: &Path, irminsul_config_path: &Path) -> Result<()> {
    let strategy_config = StrategyConfig::load(config_path)?;
    strategy_config.validate_for_read_only_consumer()?;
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
    let irminsul_client = IrminsulClient::new(&irminsul_config);
    let kline_instruments: HashSet<Instrument> = strategy_config
        .topics
        .iter()
        .filter(|topic| topic.market_data_type == MarketDataType::Kline)
        .map(|topic| topic.instrument)
        .collect();
    let kline_history_client_option = if kline_instruments.is_empty() {
        None
    } else {
        Some(KlineHistoryClient::new(
            strategy_config.provider_address,
            strategy_config.demo,
            strategy_config.speed_mode(),
        )?)
    };
    let (kline_history_sender, kline_history_receiver) = unbounded_channel::<KlineHistories>();
    let runtime = StrategyNonHotPathRuntime::start(&strategy_config)?;
    let handle = runtime.handle();
    let (row_sender, row_receiver) = unbounded_channel();
    handle.spawn(run_writer(row_receiver, irminsul_client));
    let kline_history_fetch_option = kline_history_client_option.map(|client| KlineHistoryFetch {
        client,
        instruments: kline_instruments,
        sender: kline_history_sender,
        runtime: handle,
    });
    let recorder = Recorder::new(row_sender);
    let mut consumer = RecorderConsumer {
        recorder,
        kline_history_receiver,
        kline_history_fetch_option,
    };
    launch::run_consumer(&strategy_config, &mut consumer, runtime)
}

struct Recorder {
    rows: UnboundedSender<RecorderRow>,
    windows: HashMap<Instrument, OrderBookWindow>,
    /// Live bars held until history arrives, so history and live can be merged and deduplicated by
    /// open time. `None` once history is loaded, so the buffer is dropped with its last use.
    buffered_live_option: Option<HashMap<Instrument, BTreeMap<NonZeroU64, Kline>>>,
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
            buffered_live_option: Some(HashMap::new()),
        }
    }

    fn send(&self, row: RecorderRow) {
        if self.rows.send(row).is_err() {
            panic!("the database writer stopped");
        }
    }

    fn on_kline(&mut self, kline: &Kline) {
        // A live copy of a history bar that arrives after history is loaded is written again; the
        // `klines` table's `ReplacingMergeTree` collapses rows that share an open time.
        if let Some(buffered_live) = &mut self.buffered_live_option {
            buffered_live
                .entry(kline.instrument)
                .or_default()
                .insert(kline.open_time_nanoseconds, *kline);
        } else {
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
        let Some(mut buffered_live) = self.buffered_live_option.take() else {
            panic!("k line history is loaded once");
        };
        let instrument_count = histories.len();
        let mut klines = Vec::new();
        for (instrument, result) in histories {
            let history = match result {
                Ok(history) => history,
                Err(reason) => {
                    warn!("failed to fetch k line history for {instrument}: {reason}");
                    Vec::new()
                }
            };
            let live = buffered_live.remove(&instrument).unwrap_or_default();
            let mut merged: BTreeMap<NonZeroU64, Kline> = history
                .into_iter()
                .map(|kline| (kline.open_time_nanoseconds, kline))
                .collect();
            merged.extend(live);
            klines.extend(merged.into_values());
        }
        // An instrument absent from the response has no history; its buffered live bars still count.
        for live in buffered_live.into_values() {
            klines.extend(live.into_values());
        }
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

struct KlineHistoryFetch {
    client: KlineHistoryClient,
    instruments: HashSet<Instrument>,
    sender: UnboundedSender<KlineHistories>,
    runtime: Handle,
}

struct RecorderConsumer {
    recorder: Recorder,
    kline_history_receiver: UnboundedReceiver<KlineHistories>,
    kline_history_fetch_option: Option<KlineHistoryFetch>,
}

impl RecorderConsumer {
    fn drain_history(&mut self) {
        while let Ok(histories) = self.kline_history_receiver.try_recv() {
            self.recorder.on_kline_history(histories);
        }
    }
}

impl MarketDataConsumer for RecorderConsumer {
    fn on_start(&mut self) {
        if let Some(fetch) = self.kline_history_fetch_option.take() {
            let instrument_count = fetch.instruments.len();
            info!("fetching k line history for {instrument_count} instruments");
            fetch.runtime.spawn(async move {
                let histories = fetch
                    .client
                    .fetch(&fetch.instruments)
                    .await
                    .expect("fetching k line history is expected to succeed");
                let _ = fetch.sender.send(histories);
            });
        }
    }

    fn on_market_data(&mut self, data: &MarketData, _received_at_nanoseconds: NonZeroU64) {
        self.drain_history();
        match data {
            MarketData::Kline(kline) => self.recorder.on_kline(kline),
            MarketData::OrderBook(order_book) => self.recorder.on_order_book(order_book),
            _ => {}
        }
    }

    fn on_idle(&mut self, _now_nanoseconds: NonZeroU64) {
        self.drain_history();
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
            open_time: nanoseconds_to_datetime64(kline.open_time_nanoseconds.get()),
            close_time: nanoseconds_to_datetime64(kline.close_time_nanoseconds.get()),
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
        let (bid_prices, bid_sizes) = order_book
            .bids()
            .iter()
            .map(|level| (decimal_to_i128(level.price), decimal_to_i128(level.size)))
            .unzip();
        let (ask_prices, ask_sizes) = order_book
            .asks()
            .iter()
            .map(|level| (decimal_to_i128(level.price), decimal_to_i128(level.size)))
            .unzip();
        Self {
            exchange: exchange.to_string(),
            base: base.to_string(),
            quote: quote.to_string(),
            underlying_type: underlying_type.to_string(),
            exchange_time: nanoseconds_to_datetime64(exchange_time_nanoseconds),
            sequence: order_book.sequence,
            bid_prices,
            bid_sizes,
            ask_prices,
            ask_sizes,
        }
    }
}

fn nanoseconds_to_datetime64(nanoseconds: u64) -> i64 {
    i64::try_from(nanoseconds).expect("a nanosecond timestamp fits into DateTime64")
}

fn decimal_to_i128(value: FixedDecimal) -> i128 {
    let factor = 10_i128.pow(DECIMAL_SCALE - FIXED_DECIMAL_SCALE_EXPONENT);
    i128::from(value.raw())
        .checked_mul(factor)
        .expect("the fixed decimal fits into ClickHouse Decimal128(12)")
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
            _ = ticker.tick() => {
                flush_table(&client, KLINES_TABLE, &mut klines).await;
                flush_table(&client, ORDER_BOOKS_TABLE, &mut order_books).await;
            }
        }
    }
    flush_table(&client, KLINES_TABLE, &mut klines).await;
    flush_table(&client, ORDER_BOOKS_TABLE, &mut order_books).await;
}

async fn flush_table<T: RowOwned + RowWrite>(
    client: &IrminsulClient,
    table: &str,
    rows: &mut Vec<T>,
) {
    if !rows.is_empty() {
        let rows = take(rows);
        insert_with_retry(client, table, &rows).await;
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
    use super::*;
    use leyline::testing::{test_instrument, test_kline, test_order_book};
    use leyline::types::{Currency, Exchange, UnderlyingType};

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
        assert_eq!(
            1_230_000_000_000,
            decimal_to_i128("1.23".parse().expect("valid"))
        );
        assert_eq!(
            3_000_000_000_000,
            decimal_to_i128("3".parse().expect("valid"))
        );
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
