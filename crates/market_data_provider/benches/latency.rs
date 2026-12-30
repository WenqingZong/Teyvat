//! Latency of the market data path, bottom up: publish, reader fan-out, cross-thread delivery.
//! Run with `cargo bench -p market_data_provider`.
use std::collections::HashMap;
use std::hint::{black_box, spin_loop};
use std::num::NonZeroU64;
use std::path::Path;
use std::slice;
use std::sync::Barrier;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::Duration;

use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use tempfile::{TempDir, tempdir, tempdir_in};

use layline::provider_api::Subscription;
use layline::shared_memory::{MarketDataReader, MarketDataWriter};
use layline::testing::{test_kline, test_order_book};
use layline::time::{get_current_timestamp_nanoseconds, get_monotonic_timestamp_nanoseconds};
use layline::types::{
    Bbo, Currency, Exchange, FixedDecimal, Instrument, LatencyMetric, MarketData, MarketDataType,
    Price, Side, Topic, Trade, UnderlyingType,
};

const SHARED_MEMORY_DIRECTORY: &str = "/dev/shm";
const FAN_OUT_TOPIC_COUNTS: [usize; 3] = [1, 8, 64];

fn fixed(text: &str) -> FixedDecimal {
    text.parse().expect("valid bench fixed decimal")
}

/// Rings live in `/dev/shm` where it exists, as in production.
fn ring_directory() -> TempDir {
    let directory_result = if Path::new(SHARED_MEMORY_DIRECTORY).is_dir() {
        tempdir_in(SHARED_MEMORY_DIRECTORY)
    } else {
        tempdir()
    };
    directory_result.expect("temp dir creation is expected to not fail")
}

/// Distinct topics across every exchange, pair, underlying type and market data type.
fn topics(count: usize) -> Vec<Topic> {
    let currencies = [Currency::Btc, Currency::Eth, Currency::Usdt, Currency::Usdc];
    let mut topics = Vec::with_capacity(count);
    for exchange in [Exchange::Binance, Exchange::Okx] {
        for base in currencies {
            for quote in currencies {
                for underlying_type in [UnderlyingType::Spot, UnderlyingType::Perpetual] {
                    for market_data_type in [
                        MarketDataType::Bbo,
                        MarketDataType::Trade,
                        MarketDataType::OrderBook,
                    ] {
                        topics.push(Topic {
                            instrument: Instrument {
                                exchange,
                                base,
                                quote,
                                underlying_type,
                            },
                            market_data_type,
                        });
                    }
                }
            }
        }
    }
    assert!(count <= topics.len(), "only {} topics exist", topics.len());
    topics.truncate(count);
    topics
}

fn subscription(directory: &TempDir, topic: Topic) -> Subscription {
    Subscription {
        topic,
        path: topic.ring_key().file_path(directory.path()),
    }
}

fn writer(directory: &TempDir, topic: Topic) -> MarketDataWriter {
    MarketDataWriter::open(directory.path(), topic.ring_key())
        .expect("writer open is expected to not fail")
}

fn reader(subscriptions: &[Subscription]) -> MarketDataReader {
    MarketDataReader::open(subscriptions).expect("reader open is expected to not fail")
}

/// One BBO topic and one trade topic of the same instrument.
fn bbo_and_trade_topics() -> [Topic; 2] {
    [MarketDataType::Bbo, MarketDataType::Trade].map(|market_data_type| Topic {
        market_data_type,
        ..topics(1)[0]
    })
}

fn latency_metric() -> LatencyMetric {
    LatencyMetric::new_with_wall_time(
        get_current_timestamp_nanoseconds(),
        get_monotonic_timestamp_nanoseconds(),
    )
}

fn bbo(instrument: Instrument, sequence: u64) -> Bbo {
    Bbo {
        instrument,
        exchange_time_nanoseconds: None,
        latency_metric: latency_metric(),
        ask_price: fixed("101.5"),
        ask_size: fixed("2"),
        bid_price: fixed("101.4"),
        bid_size: fixed("4"),
        sequence,
    }
}

fn price(instrument: Instrument) -> Price {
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

fn trade(instrument: Instrument, sequence: u64) -> Trade {
    Trade {
        instrument,
        exchange_time_nanoseconds: None,
        latency_metric: latency_metric(),
        price: fixed("101.5"),
        size: fixed("0.25"),
        taker_side: Side::Buy,
        sequence,
    }
}

fn market_data(topic: Topic, sequence: u64) -> MarketData {
    match topic.market_data_type {
        MarketDataType::Bbo => MarketData::Bbo(bbo(topic.instrument, sequence)),
        MarketDataType::Trade => MarketData::Trade(trade(topic.instrument, sequence)),
        MarketDataType::AggregateTrade => {
            MarketData::AggregateTrade(trade(topic.instrument, sequence))
        }
        MarketDataType::OrderBook => {
            MarketData::OrderBook(test_order_book(topic.instrument, sequence))
        }
        MarketDataType::MarkPrice => MarketData::MarkPrice(price(topic.instrument)),
        MarketDataType::IndexPrice => MarketData::IndexPrice(price(topic.instrument)),
        MarketDataType::Kline => MarketData::Kline(test_kline(
            topic.instrument,
            NonZeroU64::new(1_796_203_200_000_000_000).expect("not zero"),
        )),
    }
}

fn publish_to_ring(criterion: &mut Criterion) {
    let mut group = criterion.benchmark_group("publish");
    let directory = ring_directory();
    for topic in bbo_and_trade_topics() {
        let writer = writer(&directory, topic);
        let data = market_data(topic, 1);
        group.bench_function(topic.market_data_type.to_string(), |bencher| {
            bencher.iter(|| writer.publish(black_box(&data)));
        });
    }
    group.finish();
}

/// `idle` is the pure sweep over rings without data; `one_active` adds one message on the first topic.
/// Topics share global rings per (exchange, underlying type, market data type): 64 topics span 4 rings.
fn poll_fan_out(criterion: &mut Criterion) {
    let mut group = criterion.benchmark_group("poll_fan_out");
    for topic_count in FAN_OUT_TOPIC_COUNTS {
        let directory = ring_directory();
        let subscriptions: Vec<Subscription> = topics(topic_count)
            .into_iter()
            .map(|topic| subscription(&directory, topic))
            .collect();
        let mut writers = HashMap::new();
        for subscription in &subscriptions {
            writers
                .entry(subscription.topic.ring_key())
                .or_insert_with(|| writer(&directory, subscription.topic));
        }
        let first_topic = subscriptions[0].topic;
        let first_writer = &writers[&first_topic.ring_key()];
        let reader = reader(&subscriptions);
        let data = market_data(first_topic, 1);

        group.bench_with_input(
            BenchmarkId::new("idle", topic_count),
            &reader,
            |bencher, reader| {
                bencher.iter(|| {
                    reader
                        .poll(|data, received_at_nanoseconds| {
                            black_box((data, received_at_nanoseconds));
                        })
                        .expect("poll is expected to not fail")
                });
            },
        );
        group.bench_with_input(
            BenchmarkId::new("one_active", topic_count),
            &reader,
            |bencher, reader| {
                bencher.iter(|| {
                    first_writer.publish(&data);
                    reader
                        .poll(|data, received_at_nanoseconds| {
                            black_box((data, received_at_nanoseconds));
                        })
                        .expect("poll is expected to not fail")
                });
            },
        );
    }
    group.finish();
}

/// One-way delivery: provider write time to the reader's receive time, as `LatencyMetric` reports it.
/// The writer waits for each acknowledgement before the next message, so no queueing is measured.
fn cross_thread_latency(criterion: &mut Criterion) {
    let mut group = criterion.benchmark_group("cross_thread_latency");
    let directory = ring_directory();
    for topic in bbo_and_trade_topics() {
        let subscription = subscription(&directory, topic);
        let writer = writer(&directory, topic);
        group.bench_function(topic.market_data_type.to_string(), |bencher| {
            bencher.iter_custom(|iterations| deliver(&writer, &subscription, iterations));
        });
    }
    group.finish();
}

fn deliver(writer: &MarketDataWriter, subscription: &Subscription, iterations: u64) -> Duration {
    let acknowledged = AtomicU64::new(0);
    let total_latency_nanoseconds = AtomicU64::new(0);
    let reader_ready = Barrier::new(2);
    thread::scope(|scope| {
        scope.spawn(|| {
            let reader = reader(slice::from_ref(subscription));
            reader_ready.wait();
            while acknowledged.load(Ordering::Acquire) < iterations {
                reader
                    .poll(|data, received_at_nanoseconds| {
                        let latency_nanoseconds = received_at_nanoseconds
                            .get()
                            .saturating_sub(data.latency_metric().write_time_nanoseconds.get());
                        total_latency_nanoseconds.fetch_add(latency_nanoseconds, Ordering::Relaxed);
                        acknowledged.fetch_add(1, Ordering::Release);
                    })
                    .expect("poll is expected to not fail");
            }
        });
        reader_ready.wait();
        for delivered in 1..=iterations {
            writer.publish(&market_data(subscription.topic, delivered));
            while acknowledged.load(Ordering::Acquire) < delivered {
                spin_loop();
            }
        }
    });
    Duration::from_nanos(total_latency_nanoseconds.load(Ordering::Relaxed))
}

criterion_group!(latency, publish_to_ring, poll_fan_out, cross_thread_latency);
criterion_main!(latency);
