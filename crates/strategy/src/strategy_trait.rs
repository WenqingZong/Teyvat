use std::num::NonZeroU64;

use crate::order_manager::OrderManager;
use crate::position_manager::PositionManager;
use layline::types::MarketData;

/// A strategy's entry point: every market data message arrives here, whatever its type.
pub trait Strategy {
    fn on_market_data(
        &mut self,
        data: &MarketData,
        received_at_nanoseconds: NonZeroU64,
        order_manager: &mut OrderManager,
        position_manager: &PositionManager,
    );
}

#[cfg(test)]
mod tests {
    use rust_decimal::{Decimal, dec};

    use super::*;
    use layline::testing::{test_kline, test_order_book, test_price, test_trade};
    use layline::time::get_current_timestamp_nanoseconds;
    use layline::types::{
        Bbo, Currency, Exchange, Instrument, LatencyMetric, Side, Trade, UnderlyingType,
    };

    #[derive(Default)]
    struct Recorder {
        bbo_sequences: Vec<u64>,
        trade_sequences: Vec<u64>,
        aggregate_trade_sequences: Vec<u64>,
        order_book_sequences: Vec<u64>,
        mark_prices: Vec<Decimal>,
        index_prices: Vec<Decimal>,
        kline_open_times: Vec<NonZeroU64>,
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

    fn instrument() -> Instrument {
        Instrument {
            exchange: Exchange::Okx,
            base: Currency::Eth,
            quote: Currency::Usdt,
            underlying_type: UnderlyingType::Perpetual,
        }
    }

    #[test]
    fn market_data_reaches_the_matching_callback() {
        let now_nanoseconds = get_current_timestamp_nanoseconds();
        let bbo = MarketData::Bbo(Bbo {
            instrument: instrument(),
            exchange_time_nanoseconds: None,
            latency_metric: LatencyMetric::new(now_nanoseconds),
            ask_price: Decimal::ONE,
            ask_size: Decimal::ONE,
            bid_price: Decimal::ONE,
            bid_size: Decimal::ONE,
            sequence: 1,
        });
        let trade = MarketData::Trade(Trade {
            instrument: instrument(),
            exchange_time_nanoseconds: None,
            latency_metric: LatencyMetric::new(now_nanoseconds),
            price: Decimal::ONE,
            size: Decimal::ONE,
            taker_side: Side::Sell,
            sequence: 2,
        });

        let mut recorder = Recorder::default();
        let mut order_manager = OrderManager::default();
        let position_manager = PositionManager;
        recorder.on_market_data(&bbo, now_nanoseconds, &mut order_manager, &position_manager);
        recorder.on_market_data(
            &trade,
            now_nanoseconds,
            &mut order_manager,
            &position_manager,
        );
        let aggregate_trade = MarketData::AggregateTrade(test_trade(instrument(), 3));
        recorder.on_market_data(
            &aggregate_trade,
            now_nanoseconds,
            &mut order_manager,
            &position_manager,
        );
        let order_book = MarketData::OrderBook(test_order_book(instrument(), 4));
        recorder.on_market_data(
            &order_book,
            now_nanoseconds,
            &mut order_manager,
            &position_manager,
        );
        let mark_price = MarketData::MarkPrice(test_price(instrument()));
        recorder.on_market_data(
            &mark_price,
            now_nanoseconds,
            &mut order_manager,
            &position_manager,
        );
        let index_price = MarketData::IndexPrice(test_price(instrument()));
        recorder.on_market_data(
            &index_price,
            now_nanoseconds,
            &mut order_manager,
            &position_manager,
        );
        let kline = MarketData::Kline(test_kline(
            instrument(),
            NonZeroU64::new(1_796_203_200_000_000_000).expect("not zero"),
        ));
        recorder.on_market_data(
            &kline,
            now_nanoseconds,
            &mut order_manager,
            &position_manager,
        );
        assert_eq!(vec![1], recorder.bbo_sequences);
        assert_eq!(vec![2], recorder.trade_sequences);
        assert_eq!(vec![3], recorder.aggregate_trade_sequences);
        assert_eq!(vec![4], recorder.order_book_sequences);
        assert_eq!(vec![dec!(101.5)], recorder.mark_prices);
        assert_eq!(vec![dec!(101.5)], recorder.index_prices);
        assert_eq!(
            vec![NonZeroU64::new(1_796_203_200_000_000_000).expect("not zero")],
            recorder.kline_open_times
        );
    }
}
