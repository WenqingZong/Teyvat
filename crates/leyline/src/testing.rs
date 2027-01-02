//! Fixtures for the tests of every crate, so each test does not spell out the same instrument.
//! Production code never calls these.
use std::collections::HashMap;
use std::fs::{Permissions, set_permissions, write};
use std::num::{NonZeroU32, NonZeroU64};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use secrecy::SecretBox;

use crate::celestia::latency::{LatencyPercentiles, LatencyReport, Percentiles};
use crate::noise::{StaticKey, generate_keypair};
use crate::process_metrics::{MemoryUsage, ProcessMetrics, ThreadSample};
use crate::time::{Clock, get_current_timestamp_nanoseconds, get_monotonic_timestamp_nanoseconds};
use crate::types::{
    Bbo, Currency, Exchange, FixedDecimal, Instrument, KLINE_INTERVAL_NANOSECONDS, Kline,
    LatencyMetric, MarketDataType, ORDER_BOOK_DEPTH, OrderBook, Price, PriceLevel, Side,
    Subscription, Topic, Trade, UnderlyingType,
};

pub fn test_instrument(
    exchange: Exchange,
    base: Currency,
    quote: Currency,
    underlying_type: UnderlyingType,
) -> Instrument {
    Instrument {
        exchange,
        base,
        quote,
        underlying_type,
    }
}

/// Clones share one time, so a test can move the clock it handed to the code under test.
#[derive(Clone, Debug)]
pub struct MockClock {
    now_nanoseconds: Arc<AtomicU64>,
}

impl MockClock {
    pub fn new(now_nanoseconds: NonZeroU64) -> Self {
        Self {
            now_nanoseconds: Arc::new(AtomicU64::new(now_nanoseconds.get())),
        }
    }

    pub fn advance(&self, duration: Duration) {
        let nanoseconds = u64::try_from(duration.as_nanos()).expect("test durations fit in u64");
        self.now_nanoseconds
            .fetch_add(nanoseconds, Ordering::SeqCst);
    }
}

impl Clock for MockClock {
    fn now(&self) -> NonZeroU64 {
        NonZeroU64::new(self.now_nanoseconds.load(Ordering::SeqCst))
            .expect("MockClock starts above zero and only moves forward")
    }

    fn monotonic_now(&self) -> NonZeroU64 {
        self.now()
    }
}

#[test]
fn mock_clock_clones_share_time() {
    let start_nanoseconds = NonZeroU64::new(1_000).expect("1000 is not zero");
    let clock = MockClock::new(start_nanoseconds);
    let handle = clock.clone();
    handle.advance(Duration::from_nanos(500));
    assert_eq!(1_500, clock.now().get());
}

pub fn test_topic(instrument: Instrument, market_data_type: MarketDataType) -> Topic {
    Topic {
        instrument,
        market_data_type,
    }
}

pub fn test_subscription(root_directory: &Path, topic: Topic) -> Subscription {
    Subscription {
        topic,
        path: topic.ring_key().file_path(root_directory),
    }
}

/// A two-thread sample with every field set, as Celestia sends it.
pub fn test_process_metrics() -> ProcessMetrics {
    ProcessMetrics {
        timestamp_seconds: NonZeroU32::new(1_800_000_000).expect("not zero"),
        cpu_percent: 12.5,
        memory: MemoryUsage {
            anonymous_kibibytes: 4096,
            file_kibibytes: 8192,
            shared_memory_kibibytes: 1024,
        },
        open_file_descriptors: 12,
        voluntary_context_switches_per_second: 3.5,
        involuntary_context_switches_per_second: 0.5,
        tcp_received_bytes_per_second: 1024.0,
        tcp_sent_bytes_per_second: 512.0,
        threads: vec![
            ThreadSample {
                thread_id: 100,
                name: "main".to_owned(),
                cpu_percent: 12.0,
                voluntary_context_switches_per_second: 3.0,
                involuntary_context_switches_per_second: 0.5,
            },
            ThreadSample {
                thread_id: 101,
                name: "process_monitor".to_owned(),
                cpu_percent: 0.5,
                voluntary_context_switches_per_second: 0.5,
                involuntary_context_switches_per_second: 0.0,
            },
        ],
        sampling_duration_microseconds: 2000,
    }
}

/// One window's latency of one ring, with every field set, as a strategy reports it.
pub fn test_latency_report() -> LatencyReport {
    let percentiles = Percentiles {
        p50: 1_000,
        p90: 2_000,
        p99: 3_000,
        p999: 4_000,
        max: 5_000,
    };
    let ring_key = test_topic(
        test_instrument(
            Exchange::Binance,
            Currency::Btc,
            Currency::Usdt,
            UnderlyingType::Perpetual,
        ),
        MarketDataType::Bbo,
    )
    .ring_key();
    LatencyReport::new(
        NonZeroU64::new(1_800_000_000_000_000_000).expect("not zero"),
        NonZeroU64::new(1_800_000_060_000_000_000).expect("not zero"),
        25.0,
        HashMap::from([(
            ring_key,
            LatencyPercentiles {
                sample_count: 10,
                provider: percentiles,
                provider_wait: percentiles,
                provider_decode: percentiles,
                provider_parse: percentiles,
                provider_queue: percentiles,
                transport: percentiles,
                internal: percentiles,
                strategy_parse: percentiles,
                network: Some(percentiles),
                negative_network_sample_count: 0,
            },
        )]),
    )
}

fn fixed(text: &str) -> FixedDecimal {
    text.parse().expect("test fixed decimal is valid")
}

fn test_latency_metric() -> LatencyMetric {
    LatencyMetric::new_with_wall_time(
        get_current_timestamp_nanoseconds(),
        get_monotonic_timestamp_nanoseconds(),
    )
}

pub fn test_bbo(instrument: Instrument, sequence: u64) -> Bbo {
    Bbo {
        instrument,
        exchange_time_nanoseconds: None,
        latency_metric: test_latency_metric(),
        ask_price: fixed("101.5"),
        ask_size: fixed("2"),
        bid_price: fixed("101.4"),
        bid_size: fixed("4"),
        sequence,
    }
}

pub fn test_trade(instrument: Instrument, sequence: u64) -> Trade {
    Trade {
        instrument,
        exchange_time_nanoseconds: None,
        latency_metric: test_latency_metric(),
        price: fixed("101.5"),
        size: fixed("0.25"),
        taker_side: Side::Buy,
        sequence,
    }
}

pub fn test_price(instrument: Instrument) -> Price {
    let exchange_time_nanoseconds = get_current_timestamp_nanoseconds();
    Price {
        instrument,
        exchange_time_nanoseconds,
        latency_metric: LatencyMetric::new_with_wall_time(
            exchange_time_nanoseconds,
            get_monotonic_timestamp_nanoseconds(),
        ),
        price: fixed("101.5"),
    }
}

pub fn test_kline(instrument: Instrument, open_time_nanoseconds: NonZeroU64) -> Kline {
    Kline {
        instrument,
        exchange_time_nanoseconds: None,
        latency_metric: test_latency_metric(),
        open_time_nanoseconds,
        close_time_nanoseconds: NonZeroU64::new(
            open_time_nanoseconds.get() + KLINE_INTERVAL_NANOSECONDS,
        )
        .expect("a bar closes after it opens"),
        open_price: fixed("101"),
        high_price: fixed("102"),
        low_price: fixed("100"),
        close_price: fixed("101.5"),
        base_volume: fixed("3"),
        quote_volume: fixed("304.5"),
    }
}

pub fn test_order_book(instrument: Instrument, sequence: u64) -> OrderBook {
    let mut bid_levels = [PriceLevel::EMPTY; ORDER_BOOK_DEPTH as usize];
    let mut ask_levels = [PriceLevel::EMPTY; ORDER_BOOK_DEPTH as usize];
    let best_bid = fixed("101.4").raw();
    let best_ask = fixed("101.5").raw();
    let step = fixed("0.1").raw();
    for (index, level) in bid_levels.iter_mut().enumerate() {
        level.price =
            FixedDecimal::from_raw(best_bid - i64::try_from(index).expect("small") * step);
        level.size = fixed("4");
    }
    for (index, level) in ask_levels.iter_mut().enumerate() {
        level.price =
            FixedDecimal::from_raw(best_ask + i64::try_from(index).expect("small") * step);
        level.size = fixed("2");
    }
    OrderBook {
        instrument,
        exchange_time_nanoseconds: None,
        latency_metric: test_latency_metric(),
        bid_levels,
        ask_levels,
        bid_count: ORDER_BOOK_DEPTH,
        ask_count: ORDER_BOOK_DEPTH,
        sequence,
    }
}

/// A fresh static X25519 key pair, private and public half, both wrapped as services hold them.
pub fn test_keypair() -> (SecretBox<StaticKey>, SecretBox<StaticKey>) {
    let keypair = generate_keypair().expect("keypair generation succeeds");
    (
        SecretBox::init_with_mut(|key: &mut StaticKey| key.copy_from_slice(&keypair.private)),
        SecretBox::init_with_mut(|key: &mut StaticKey| key.copy_from_slice(&keypair.public)),
    )
}

/// The mode `crate::secrets` requires of config and key files.
const OWNER_ONLY_MODE: u32 = 0o600;

/// Writes `content` to `path` as a chmod 600 file, as configs and private keys must be.
pub fn write_secret_file(path: &Path, content: &str) {
    write(path, content).expect("writing the secret file is expected to not fail");
    set_permissions(path, Permissions::from_mode(OWNER_ONLY_MODE))
        .expect("setting permissions is expected to not fail");
}
