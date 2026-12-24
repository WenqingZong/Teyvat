use std::num::NonZeroU64;

use crate::order_manager::OrderManager;
use layline::types::MarketData;

/// A strategy's entry point: every market data message arrives here, whatever its type.
///
/// Strategies that do not trade implement only `on_market_data`. A strategy that places or cancels
/// orders overrides `on_market_data_with_orders`; the framework calls that method on the main
/// thread and passes the order manager that owns its order entry connections.
// AI TODO: 不要为Strategy trait新增方法, strategy trait只有一个on_market_data方法, 你需要增加的是on market data方法的参数
// 预计只需要新增两个参数: OrderManager的可变引用(毕竟涉及下单, 撤单, 改单), 和position manager的不可变引用.
// 我知道这会导致另外两个dummy strategy也跟着一起改动, 改就改呗, 这是为了代码更简单易懂, 为了代码的一致性. 而且, 另外两个
// dummy strategy, 只需要接收新参数就好了, 又没有真正的调用什么的, 改起来也很快.
// 另外, 这整个文件改名成strategy_trait.rs吧, 否则读起来又要产生歧义了.
pub trait Strategy {
    fn on_market_data(&mut self, _data: &MarketData, _received_at_nanoseconds: NonZeroU64) {}

    fn on_market_data_with_orders(
        &mut self,
        data: &MarketData,
        received_at_nanoseconds: NonZeroU64,
        _orders: &mut OrderManager,
    ) {
        self.on_market_data(data, received_at_nanoseconds);
    }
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
        fn on_market_data(&mut self, data: &MarketData, _received_at_nanoseconds: NonZeroU64) {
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
        recorder.on_market_data(&bbo, now_nanoseconds);
        recorder.on_market_data(&trade, now_nanoseconds);
        let aggregate_trade = MarketData::AggregateTrade(test_trade(instrument(), 3));
        recorder.on_market_data(&aggregate_trade, now_nanoseconds);
        let order_book = MarketData::OrderBook(test_order_book(instrument(), 4));
        recorder.on_market_data(&order_book, now_nanoseconds);
        let mark_price = MarketData::MarkPrice(test_price(instrument()));
        recorder.on_market_data(&mark_price, now_nanoseconds);
        let index_price = MarketData::IndexPrice(test_price(instrument()));
        recorder.on_market_data(&index_price, now_nanoseconds);
        let kline = MarketData::Kline(test_kline(
            instrument(),
            NonZeroU64::new(1_796_203_200_000_000_000).expect("not zero"),
        ));
        recorder.on_market_data(&kline, now_nanoseconds);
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
