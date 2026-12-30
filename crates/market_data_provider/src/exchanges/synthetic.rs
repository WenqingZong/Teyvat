//! TEMPORARY, development only: synthetic data standing in for venue feeds.
//! Never human-reviewed; the whole module will be deleted once real connectors land.
use std::collections::{HashMap, HashSet, VecDeque};
use std::num::NonZeroU64;

use tokio::time::{Duration, Interval, MissedTickBehavior, interval};

use crate::utils::Clock;
use layline::time::{get_current_timestamp_nanoseconds, get_monotonic_timestamp_nanoseconds};
use layline::types::{
    Bbo, FixedDecimal, Instrument, KLINE_INTERVAL_NANOSECONDS, Kline, LatencyMetric, MarketData,
    MarketDataType, ORDER_BOOK_DEPTH, OrderBook, Price, PriceLevel, Side, Topic, Trade,
};

const SYNTHETIC_INTERVAL: Duration = Duration::from_millis(10);
/// 0.01 in `10^-8` fixed-point units.
const TICK_SIZE: FixedDecimal = FixedDecimal::from_raw(1_000_000);
/// 99.99 in `10^-8` fixed-point units.
const SYNTHETIC_BID_PRICE: FixedDecimal = FixedDecimal::from_raw(9_999_000_000);
/// 1.0 in `10^-8` fixed-point units (`1000 * 0.001`).
const SYNTHETIC_SIZE: FixedDecimal = FixedDecimal::ONE;
const SYNTHETIC_KLINE_HISTORY_BARS: usize = 1_000;

/// Stand-in for a venue stream: emits one message per subscription every tick.
pub(super) struct SyntheticFeed {
    subscriptions: Vec<Topic>,
    pending: VecDeque<MarketData>,
    ticker: Interval,
    sequence: u64,
}

impl SyntheticFeed {
    pub(super) fn new() -> Self {
        let mut ticker = interval(SYNTHETIC_INTERVAL);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        Self {
            subscriptions: Vec::new(),
            pending: VecDeque::new(),
            ticker,
            sequence: 0,
        }
    }

    pub(super) fn add(&mut self, topics: &HashSet<Topic>) {
        for topic in topics {
            if !self.subscriptions.contains(topic) {
                self.subscriptions.push(*topic);
            }
        }
    }

    pub(super) fn remove(&mut self, topics: &HashSet<Topic>) {
        self.subscriptions
            .retain(|subscribed| !topics.contains(subscribed));
        self.pending.retain(|data| !topics.contains(&data.topic()));
    }

    pub(super) async fn next_event(&mut self, clock: &impl Clock) -> MarketData {
        loop {
            if let Some(data) = self.pending.pop_front() {
                return data;
            }
            self.ticker.tick().await;
            self.sequence += 1;
            let monotonic_time_nanoseconds = clock.monotonic_now();
            let wall_time_nanoseconds = clock.now();
            let latency_metric = LatencyMetric::new_with_wall_time(
                wall_time_nanoseconds,
                monotonic_time_nanoseconds,
            );
            for topic in &self.subscriptions {
                self.pending
                    .push_back(synthetic_data(*topic, latency_metric, self.sequence));
            }
        }
    }
}

/// Prices and sizes sit on the dummy trading rule's grid, as a venue's would.
fn synthetic_data(topic: Topic, latency_metric: LatencyMetric, sequence: u64) -> MarketData {
    let ask_price = SYNTHETIC_BID_PRICE
        .checked_add(TICK_SIZE)
        .expect("synthetic ask fits FixedDecimal");
    let size = SYNTHETIC_SIZE;
    match topic.market_data_type {
        MarketDataType::Bbo => MarketData::Bbo(Bbo {
            instrument: topic.instrument,
            exchange_time_nanoseconds: None,
            latency_metric,
            ask_price,
            ask_size: size,
            bid_price: SYNTHETIC_BID_PRICE,
            bid_size: size,
            sequence,
        }),
        MarketDataType::Trade => MarketData::Trade(Trade {
            instrument: topic.instrument,
            exchange_time_nanoseconds: None,
            latency_metric,
            price: ask_price,
            size,
            taker_side: Side::Buy,
            sequence,
        }),
        MarketDataType::AggregateTrade => MarketData::AggregateTrade(Trade {
            instrument: topic.instrument,
            exchange_time_nanoseconds: None,
            latency_metric,
            price: ask_price,
            size,
            taker_side: Side::Buy,
            sequence,
        }),
        MarketDataType::OrderBook => MarketData::OrderBook(OrderBook {
            instrument: topic.instrument,
            exchange_time_nanoseconds: None,
            latency_metric,
            bid_levels: synthetic_levels(SYNTHETIC_BID_PRICE, -TICK_SIZE.raw()),
            ask_levels: synthetic_levels(ask_price, TICK_SIZE.raw()),
            bid_count: ORDER_BOOK_DEPTH,
            ask_count: ORDER_BOOK_DEPTH,
            sequence,
        }),
        MarketDataType::MarkPrice => {
            MarketData::MarkPrice(synthetic_price(topic.instrument, latency_metric))
        }
        MarketDataType::IndexPrice => {
            MarketData::IndexPrice(synthetic_price(topic.instrument, latency_metric))
        }
        MarketDataType::Kline => {
            MarketData::Kline(synthetic_kline(topic.instrument, latency_metric, size))
        }
    }
}

/// The synthetic stand-in's history: the bars just before the one the live feed calls current.
pub(super) fn history(instruments: &HashSet<Instrument>) -> HashMap<Instrument, Vec<Kline>> {
    let wall_time_nanoseconds = get_current_timestamp_nanoseconds();
    let latency_metric = LatencyMetric::new_with_wall_time(
        wall_time_nanoseconds,
        get_monotonic_timestamp_nanoseconds(),
    );
    instruments
        .iter()
        .map(|instrument| (*instrument, synthetic_history(*instrument, latency_metric)))
        .collect()
}

/// The current k line bar, completed in this stand-in even though a real venue sends it only after
/// it closes.
fn synthetic_kline(
    instrument: Instrument,
    latency_metric: LatencyMetric,
    size: FixedDecimal,
) -> Kline {
    let now_nanoseconds = latency_metric.kernel_receive_wall_time_nanoseconds.get();
    let open_time_nanoseconds = now_nanoseconds - now_nanoseconds % KLINE_INTERVAL_NANOSECONDS;
    synthetic_kline_at(
        instrument,
        latency_metric,
        size,
        NonZeroU64::new(open_time_nanoseconds).expect("a synthetic bar opens after the epoch"),
        Some(latency_metric.kernel_receive_wall_time_nanoseconds),
    )
}

fn synthetic_history(instrument: Instrument, latency_metric: LatencyMetric) -> Vec<Kline> {
    let now_nanoseconds = latency_metric.kernel_receive_wall_time_nanoseconds.get();
    let current_open_nanoseconds = now_nanoseconds - now_nanoseconds % KLINE_INTERVAL_NANOSECONDS;
    (0..SYNTHETIC_KLINE_HISTORY_BARS)
        .rev()
        .map(|bars_ago| {
            let open_time_nanoseconds =
                current_open_nanoseconds - (bars_ago as u64 + 1) * KLINE_INTERVAL_NANOSECONDS;
            synthetic_kline_at(
                instrument,
                latency_metric,
                SYNTHETIC_SIZE,
                NonZeroU64::new(open_time_nanoseconds)
                    .expect("a synthetic history bar opens after the epoch"),
                None,
            )
        })
        .collect()
}

fn synthetic_kline_at(
    instrument: Instrument,
    latency_metric: LatencyMetric,
    size: FixedDecimal,
    open_time_nanoseconds: NonZeroU64,
    exchange_time_nanoseconds: Option<NonZeroU64>,
) -> Kline {
    let close_price = SYNTHETIC_BID_PRICE
        .checked_add(TICK_SIZE)
        .expect("synthetic close fits FixedDecimal");
    let quote_volume = FixedDecimal::from_raw(
        i64::try_from(
            i128::from(close_price.raw()) * i128::from(size.raw())
                / i128::from(FixedDecimal::ONE.raw()),
        )
        .expect("synthetic quote volume fits FixedDecimal"),
    );
    Kline {
        instrument,
        exchange_time_nanoseconds,
        latency_metric,
        open_time_nanoseconds,
        close_time_nanoseconds: NonZeroU64::new(
            open_time_nanoseconds.get() + KLINE_INTERVAL_NANOSECONDS,
        )
        .expect("a synthetic bar closes after it opens"),
        open_price: SYNTHETIC_BID_PRICE,
        high_price: close_price,
        low_price: SYNTHETIC_BID_PRICE,
        close_price,
        base_volume: size,
        quote_volume,
    }
}

/// A synthetic event happens now, so its exchange time is the kernel receive wall-clock time.
fn synthetic_price(instrument: Instrument, latency_metric: LatencyMetric) -> Price {
    Price {
        instrument,
        exchange_time_nanoseconds: latency_metric.kernel_receive_wall_time_nanoseconds,
        latency_metric,
        price: SYNTHETIC_BID_PRICE,
    }
}

fn synthetic_levels(
    best_price: FixedDecimal,
    step_raw: i64,
) -> [PriceLevel; ORDER_BOOK_DEPTH as usize] {
    let mut levels = [PriceLevel::EMPTY; ORDER_BOOK_DEPTH as usize];
    for (index, level) in levels.iter_mut().enumerate() {
        level.price = FixedDecimal::from_raw(
            best_price.raw() + step_raw * i64::try_from(index).expect("small index"),
        );
        level.size = SYNTHETIC_SIZE;
    }
    levels
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::utils::RealClock;
    use layline::testing::{test_instrument, test_topic};
    use layline::time::{get_current_timestamp_nanoseconds, get_monotonic_timestamp_nanoseconds};
    use layline::types::{Currency, Exchange, Instrument, UnderlyingType};

    fn default_latency_metric() -> LatencyMetric {
        LatencyMetric::new_with_wall_time(
            get_current_timestamp_nanoseconds(),
            get_monotonic_timestamp_nanoseconds(),
        )
    }

    fn instrument() -> Instrument {
        test_instrument(
            Exchange::Binance,
            Currency::Eth,
            Currency::Usdt,
            UnderlyingType::Spot,
        )
    }

    fn topic(market_data_type: MarketDataType) -> Topic {
        test_topic(instrument(), market_data_type)
    }

    #[tokio::test]
    async fn feed_emits_one_message_per_subscription_per_tick() {
        let mut feed = SyntheticFeed::new();
        feed.add(&HashSet::from([topic(MarketDataType::Bbo)]));
        feed.add(&HashSet::from([topic(MarketDataType::Bbo)]));
        feed.add(&HashSet::from([topic(MarketDataType::Trade)]));

        let first = feed.next_event(&RealClock).await.topic();
        let second = feed.next_event(&RealClock).await.topic();
        assert_eq!(instrument(), first.instrument);
        assert_eq!(MarketDataType::Bbo, first.market_data_type);
        assert_eq!(MarketDataType::Trade, second.market_data_type);
        assert!(feed.pending.is_empty());
    }

    #[tokio::test]
    async fn removed_subscription_stops_emitting() {
        let mut feed = SyntheticFeed::new();
        feed.add(&HashSet::from([topic(MarketDataType::Bbo)]));
        feed.add(&HashSet::from([topic(MarketDataType::Trade)]));
        assert_eq!(
            MarketDataType::Bbo,
            feed.next_event(&RealClock).await.topic().market_data_type
        );

        feed.remove(&HashSet::from([topic(MarketDataType::Trade)]));
        assert!(feed.pending.is_empty());
        for _ in 0..3 {
            assert_eq!(
                MarketDataType::Bbo,
                feed.next_event(&RealClock).await.topic().market_data_type
            );
        }
    }

    #[test]
    fn synthetic_order_book_has_ten_levels_per_side() {
        let MarketData::OrderBook(order_book) = synthetic_data(
            topic(MarketDataType::OrderBook),
            default_latency_metric(),
            1,
        ) else {
            panic!("an order book topic is expected to produce an order book");
        };
        assert_eq!(10, order_book.bids().len());
        assert_eq!(10, order_book.asks().len());
        assert_eq!(
            Some(TICK_SIZE),
            order_book.asks()[0]
                .price
                .checked_sub(order_book.bids()[0].price)
        );
        assert_eq!(
            Some(TICK_SIZE),
            order_book.bids()[0]
                .price
                .checked_sub(order_book.bids()[1].price)
        );
        assert_eq!(
            Some(TICK_SIZE),
            order_book.asks()[1]
                .price
                .checked_sub(order_book.asks()[0].price)
        );
        assert_eq!(FixedDecimal::ONE, order_book.bids()[0].size);
    }

    #[test]
    fn synthetic_kline_is_a_completed_bar() {
        let MarketData::Kline(kline) =
            synthetic_data(topic(MarketDataType::Kline), default_latency_metric(), 1)
        else {
            panic!("a kline topic is expected to produce a kline");
        };
        assert_eq!(
            kline.open_time_nanoseconds.get() + KLINE_INTERVAL_NANOSECONDS,
            kline.close_time_nanoseconds.get()
        );
        assert_eq!(
            0,
            kline.open_time_nanoseconds.get() % KLINE_INTERVAL_NANOSECONDS
        );
        assert!(kline.high_price >= kline.open_price);
        assert!(kline.low_price <= kline.close_price);
        assert!(kline.base_volume > FixedDecimal::ZERO);
        assert!(kline.quote_volume > FixedDecimal::ZERO);
    }

    #[test]
    fn synthetic_history_is_oldest_first_and_ends_before_the_live_bar() {
        let histories = history(&HashSet::from([instrument()]));
        let klines = histories
            .get(&instrument())
            .expect("the requested instrument has history");
        assert_eq!(SYNTHETIC_KLINE_HISTORY_BARS, klines.len());
        assert!(
            klines
                .windows(2)
                .all(|pair| pair[0].close_time_nanoseconds == pair[1].open_time_nanoseconds)
        );
        let last = klines.last().expect("history is not empty");
        assert_eq!(None, last.exchange_time_nanoseconds);
        assert_eq!(
            0,
            last.close_time_nanoseconds.get() % KLINE_INTERVAL_NANOSECONDS
        );
        assert!(last.close_time_nanoseconds.get() <= get_current_timestamp_nanoseconds().get());
    }

    #[test]
    fn synthetic_prices_follow_trading_rule() {
        let MarketData::Bbo(bbo) =
            synthetic_data(topic(MarketDataType::Bbo), default_latency_metric(), 1)
        else {
            panic!("a bbo topic is expected to produce a bbo");
        };
        assert_eq!(Some(TICK_SIZE), bbo.ask_price.checked_sub(bbo.bid_price));
        assert_eq!(FixedDecimal::ONE, bbo.bid_size);
    }

    #[test]
    fn synthetic_kline_and_price_exchange_times_use_the_wall_clock() {
        let wall_time_nanoseconds = NonZeroU64::new(1_800_000_000_000_000_000).expect("not zero");
        let monotonic_time_nanoseconds = NonZeroU64::new(5_000_000_000).expect("not zero");
        let latency_metric =
            LatencyMetric::new_with_wall_time(wall_time_nanoseconds, monotonic_time_nanoseconds);

        let MarketData::Kline(kline) =
            synthetic_data(topic(MarketDataType::Kline), latency_metric, 1)
        else {
            panic!("a kline topic is expected to produce a kline");
        };
        assert_eq!(Some(wall_time_nanoseconds), kline.exchange_time_nanoseconds);

        for market_data_type in [MarketDataType::MarkPrice, MarketDataType::IndexPrice] {
            let price = match synthetic_data(topic(market_data_type), latency_metric, 1) {
                MarketData::MarkPrice(price) | MarketData::IndexPrice(price) => price,
                other => panic!("{other:?} is not a price"),
            };
            assert_eq!(wall_time_nanoseconds, price.exchange_time_nanoseconds);
            assert_eq!(
                monotonic_time_nanoseconds,
                price.latency_metric.kernel_receive_time_nanoseconds
            );
        }
    }

    #[test]
    fn synthetic_history_uses_monotonic_phase_times_and_a_wall_clock_receive_time() {
        let before_wall = get_current_timestamp_nanoseconds();
        let before_monotonic = get_monotonic_timestamp_nanoseconds();
        let histories = history(&HashSet::from([instrument()]));
        let after_monotonic = get_monotonic_timestamp_nanoseconds();
        let after_wall = get_current_timestamp_nanoseconds();
        let kline = histories
            .get(&instrument())
            .expect("the requested instrument has history")
            .first()
            .expect("history is not empty");
        assert_eq!(None, kline.exchange_time_nanoseconds);
        assert!(kline.latency_metric.kernel_receive_wall_time_nanoseconds >= before_wall);
        assert!(kline.latency_metric.kernel_receive_wall_time_nanoseconds <= after_wall);
        assert!(kline.latency_metric.kernel_receive_time_nanoseconds >= before_monotonic);
        assert!(kline.latency_metric.kernel_receive_time_nanoseconds <= after_monotonic);
    }
}
