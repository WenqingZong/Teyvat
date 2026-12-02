use std::num::NonZeroU64;

use layline::types::{Bbo, Kline, MarketData, OrderBook, Price, Trade};

pub trait Strategy {
    fn on_bbo(&mut self, bbo: &Bbo, received_at_nanoseconds: NonZeroU64);

    fn on_trade(&mut self, trade: &Trade, received_at_nanoseconds: NonZeroU64);

    fn on_aggregate_trade(&mut self, trade: &Trade, received_at_nanoseconds: NonZeroU64);

    fn on_order_book(&mut self, order_book: &OrderBook, received_at_nanoseconds: NonZeroU64);

    fn on_mark_price(&mut self, price: &Price, received_at_nanoseconds: NonZeroU64);

    fn on_index_price(&mut self, price: &Price, received_at_nanoseconds: NonZeroU64);

    fn on_kline(&mut self, kline: &Kline, received_at_nanoseconds: NonZeroU64);

    fn on_market_data(&mut self, data: &MarketData, received_at_nanoseconds: NonZeroU64) {
        match data {
            MarketData::Bbo(bbo) => self.on_bbo(bbo, received_at_nanoseconds),
            MarketData::Trade(trade) => self.on_trade(trade, received_at_nanoseconds),
            MarketData::AggregateTrade(trade) => {
                self.on_aggregate_trade(trade, received_at_nanoseconds)
            }
            MarketData::OrderBook(order_book) => {
                self.on_order_book(order_book, received_at_nanoseconds)
            }
            MarketData::MarkPrice(price) => self.on_mark_price(price, received_at_nanoseconds),
            MarketData::IndexPrice(price) => self.on_index_price(price, received_at_nanoseconds),
            MarketData::Kline(kline) => self.on_kline(kline, received_at_nanoseconds),
        }
    }
}

#[cfg(test)]
mod tests {
    use rust_decimal::{Decimal, dec};

    use super::*;
    use layline::testing::{test_kline, test_order_book, test_price, test_trade};
    use layline::time::get_current_timestamp_nanoseconds;
    use layline::types::{Currency, Exchange, Instrument, LatencyMetric, Side, UnderlyingType};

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
        fn on_bbo(&mut self, bbo: &Bbo, _received_at_nanoseconds: NonZeroU64) {
            self.bbo_sequences.push(bbo.sequence);
        }

        fn on_trade(&mut self, trade: &Trade, _received_at_nanoseconds: NonZeroU64) {
            self.trade_sequences.push(trade.sequence);
        }

        fn on_aggregate_trade(&mut self, trade: &Trade, _received_at_nanoseconds: NonZeroU64) {
            self.aggregate_trade_sequences.push(trade.sequence);
        }

        fn on_order_book(&mut self, order_book: &OrderBook, _received_at_nanoseconds: NonZeroU64) {
            self.order_book_sequences.push(order_book.sequence);
        }

        fn on_mark_price(&mut self, price: &Price, _received_at_nanoseconds: NonZeroU64) {
            self.mark_prices.push(price.price);
        }

        fn on_index_price(&mut self, price: &Price, _received_at_nanoseconds: NonZeroU64) {
            self.index_prices.push(price.price);
        }

        fn on_kline(&mut self, kline: &Kline, _received_at_nanoseconds: NonZeroU64) {
            self.kline_open_times.push(kline.open_time_nanoseconds);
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
            latency_metric: LatencyMetric::received(now_nanoseconds),
            ask_price: Decimal::ONE,
            ask_size: Decimal::ONE,
            bid_price: Decimal::ONE,
            bid_size: Decimal::ONE,
            sequence: 1,
        });
        let trade = MarketData::Trade(Trade {
            instrument: instrument(),
            exchange_time_nanoseconds: None,
            latency_metric: LatencyMetric::received(now_nanoseconds),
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
