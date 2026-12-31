//! Traits and execution context implemented by strategy and consumer processes.

use std::num::NonZeroU64;

use crate::order_manager::{OrderEvent, OrderManager};
use crate::position_manager::PositionManager;
use crate::protocol::PositionUpdate;
use layline::types::MarketData;

/// Read-only market data consumer interface (`latency_analyzer`, `market_data_recorder`).
///
/// Runs on Hot Core 1 without trading credentials, order manager or private venue streams.
pub trait MarketDataConsumer {
    /// Invoked once on the polling thread right before the ring polling loop begins.
    fn on_start(&mut self) {}

    /// Invoked for every market data message read from the shared-memory rings.
    fn on_market_data(&mut self, data: &MarketData, received_at_nanoseconds: NonZeroU64);

    /// Invoked periodically so timers and background channel checks advance even when rings are quiet.
    fn on_idle(&mut self, _now_nanoseconds: NonZeroU64) {}
}

/// Framework-owned execution handles borrowed by a trading [`Strategy`] during callbacks.
///
/// Strategy-specific state (such as latest BBO caches, rolling K-lines or alpha signals) belongs on
/// the struct implementing [`Strategy`] (`&mut self`), never here.
pub struct ExecutionContext<'a> {
    pub order_manager: &'a mut OrderManager,
    pub position_manager: &'a PositionManager,
}

/// Trading strategy entry points on Hot Core 1.
///
/// The framework synchronizes [`OrderManager`] and [`PositionManager`] **before** firing
/// [`Self::on_order_event`] or [`Self::on_position_update`]; those callbacks have empty default
/// implementations and serve purely to let latency-sensitive strategies react immediately.
pub trait Strategy {
    /// Called once before the polling loop starts.
    fn on_start(&mut self, _context: &mut ExecutionContext<'_>) {}

    /// Called for every market data message read from the shared-memory rings.
    fn on_market_data(
        &mut self,
        data: &MarketData,
        received_at_nanoseconds: NonZeroU64,
        context: &mut ExecutionContext<'_>,
    );

    /// Called after the framework has applied one order event.
    fn on_order_event(&mut self, _event: &OrderEvent, _context: &mut ExecutionContext<'_>) {}

    /// Called after the framework has applied one position or balance update.
    fn on_position_update(
        &mut self,
        _update: &PositionUpdate,
        _context: &mut ExecutionContext<'_>,
    ) {
    }

    /// Called periodically so timers and background channel checks advance when rings are quiet.
    fn on_idle(&mut self, _now_nanoseconds: NonZeroU64, _context: &mut ExecutionContext<'_>) {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use layline::testing::{test_kline, test_order_book, test_price, test_trade};
    use layline::time::get_current_timestamp_nanoseconds;
    use layline::types::{
        Bbo, Currency, Exchange, FixedDecimal, Instrument, LatencyMetric, Side, Trade,
        UnderlyingType,
    };

    #[derive(Default)]
    struct Recorder {
        bbo_sequences: Vec<u64>,
        trade_sequences: Vec<u64>,
        aggregate_trade_sequences: Vec<u64>,
        order_book_sequences: Vec<u64>,
        mark_prices: Vec<FixedDecimal>,
        index_prices: Vec<FixedDecimal>,
        kline_open_times: Vec<NonZeroU64>,
    }

    impl Strategy for Recorder {
        fn on_market_data(
            &mut self,
            data: &MarketData,
            _received_at_nanoseconds: NonZeroU64,
            _context: &mut ExecutionContext<'_>,
        ) {
            match data {
                MarketData::Bbo(bbo) => self.bbo_sequences.push(bbo.sequence),
                MarketData::Trade(trade) => self.trade_sequences.push(trade.sequence),
                MarketData::AggregateTrade(trade) => {
                    self.aggregate_trade_sequences.push(trade.sequence)
                }
                MarketData::OrderBook(order_book) => {
                    self.order_book_sequences.push(order_book.sequence)
                }
                MarketData::MarkPrice(price) => self.mark_prices.push(price.price),
                MarketData::IndexPrice(price) => self.index_prices.push(price.price),
                MarketData::Kline(kline) => self.kline_open_times.push(kline.open_time_nanoseconds),
            }
        }
    }

    #[derive(Default)]
    struct ConsumerRecorder {
        bbo_sequences: Vec<u64>,
    }

    impl MarketDataConsumer for ConsumerRecorder {
        fn on_market_data(&mut self, data: &MarketData, _received_at_nanoseconds: NonZeroU64) {
            if let MarketData::Bbo(bbo) = data {
                self.bbo_sequences.push(bbo.sequence);
            }
        }
    }

    fn instrument() -> Instrument {
        Instrument {
            exchange: Exchange::Okx,
            base: Currency::Eth,
            quote: Currency::Usdt,
            underlying_type: UnderlyingType::Perpetual,
        }
    }

    #[test]
    fn market_data_reaches_strategy_and_consumer_callbacks() {
        let now_nanoseconds = get_current_timestamp_nanoseconds();
        let bbo = MarketData::Bbo(Bbo {
            instrument: instrument(),
            exchange_time_nanoseconds: None,
            latency_metric: LatencyMetric::new(now_nanoseconds),
            ask_price: FixedDecimal::ONE,
            ask_size: FixedDecimal::ONE,
            bid_price: FixedDecimal::ONE,
            bid_size: FixedDecimal::ONE,
            sequence: 1,
        });
        let trade = MarketData::Trade(Trade {
            instrument: instrument(),
            exchange_time_nanoseconds: None,
            latency_metric: LatencyMetric::new(now_nanoseconds),
            price: FixedDecimal::ONE,
            size: FixedDecimal::ONE,
            taker_side: Side::Sell,
            sequence: 2,
        });

        let mut recorder = Recorder::default();
        let mut order_manager = OrderManager::default();
        let position_manager = PositionManager::default();
        let mut context = ExecutionContext {
            order_manager: &mut order_manager,
            position_manager: &position_manager,
        };
        recorder.on_start(&mut context);
        recorder.on_market_data(&bbo, now_nanoseconds, &mut context);
        recorder.on_market_data(&trade, now_nanoseconds, &mut context);
        let aggregate_trade = MarketData::AggregateTrade(test_trade(instrument(), 3));
        recorder.on_market_data(&aggregate_trade, now_nanoseconds, &mut context);
        let order_book = MarketData::OrderBook(test_order_book(instrument(), 4));
        recorder.on_market_data(&order_book, now_nanoseconds, &mut context);
        let mark_price = MarketData::MarkPrice(test_price(instrument()));
        recorder.on_market_data(&mark_price, now_nanoseconds, &mut context);
        let index_price = MarketData::IndexPrice(test_price(instrument()));
        recorder.on_market_data(&index_price, now_nanoseconds, &mut context);
        let kline = MarketData::Kline(test_kline(
            instrument(),
            NonZeroU64::new(1_796_203_200_000_000_000).expect("not zero"),
        ));
        recorder.on_market_data(&kline, now_nanoseconds, &mut context);
        recorder.on_idle(now_nanoseconds, &mut context);

        let mut consumer_recorder = ConsumerRecorder::default();
        consumer_recorder.on_start();
        consumer_recorder.on_market_data(&bbo, now_nanoseconds);
        consumer_recorder.on_idle(now_nanoseconds);

        assert_eq!(vec![1], recorder.bbo_sequences);
        assert_eq!(vec![1], consumer_recorder.bbo_sequences);
        assert_eq!(vec![2], recorder.trade_sequences);
        assert_eq!(vec![3], recorder.aggregate_trade_sequences);
        assert_eq!(vec![4], recorder.order_book_sequences);
        let expected_price: FixedDecimal = "101.5".parse().expect("valid");
        assert_eq!(vec![expected_price], recorder.mark_prices);
        assert_eq!(vec![expected_price], recorder.index_prices);
        assert_eq!(
            vec![NonZeroU64::new(1_796_203_200_000_000_000).expect("not zero")],
            recorder.kline_open_times
        );
    }
}
