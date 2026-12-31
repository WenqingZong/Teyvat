use std::num::NonZeroU64;

use crate::types::{Bbo, Kline, LatencyMetric, MarketDataType, OrderBook, Price, Topic, Trade};

// Deliberately inline: boxing the order book would add an allocation on the market data path. The
// enum is about 730 bytes; revisit if latency measurements show the copies matter.
/// One normalized market data message read from a shared-memory ring.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MarketData {
    Bbo(Bbo),
    Trade(Trade),
    /// Shares `Trade`'s layout; the variant tells which ring and topic it belongs to.
    AggregateTrade(Trade),
    OrderBook(OrderBook),
    MarkPrice(Price),
    IndexPrice(Price),
    Kline(Kline),
}

impl MarketData {
    /// The timestamps every variant carries, for a strategy that records latency generically.
    pub fn latency_metric(&self) -> LatencyMetric {
        match self {
            MarketData::Bbo(bbo) => bbo.latency_metric,
            MarketData::Trade(trade) | MarketData::AggregateTrade(trade) => trade.latency_metric,
            MarketData::OrderBook(order_book) => order_book.latency_metric,
            MarketData::MarkPrice(price) | MarketData::IndexPrice(price) => price.latency_metric,
            MarketData::Kline(kline) => kline.latency_metric,
        }
    }

    /// Records when the provider finished parsing this message's venue payload.
    pub fn record_parsed_time(&mut self, parsed_time_nanoseconds: NonZeroU64) {
        let latency_metric = match self {
            MarketData::Bbo(bbo) => &mut bbo.latency_metric,
            MarketData::Trade(trade) | MarketData::AggregateTrade(trade) => {
                &mut trade.latency_metric
            }
            MarketData::OrderBook(order_book) => &mut order_book.latency_metric,
            MarketData::MarkPrice(price) | MarketData::IndexPrice(price) => {
                &mut price.latency_metric
            }
            MarketData::Kline(kline) => &mut kline.latency_metric,
        };
        latency_metric.record_parsed(parsed_time_nanoseconds);
    }

    /// The topic this message belongs to.
    pub fn topic(&self) -> Topic {
        match self {
            MarketData::Bbo(bbo) => Topic {
                instrument: bbo.instrument,
                market_data_type: MarketDataType::Bbo,
            },
            MarketData::Trade(trade) => Topic {
                instrument: trade.instrument,
                market_data_type: MarketDataType::Trade,
            },
            MarketData::AggregateTrade(trade) => Topic {
                instrument: trade.instrument,
                market_data_type: MarketDataType::AggregateTrade,
            },
            MarketData::OrderBook(order_book) => Topic {
                instrument: order_book.instrument,
                market_data_type: MarketDataType::OrderBook,
            },
            MarketData::MarkPrice(price) => Topic {
                instrument: price.instrument,
                market_data_type: MarketDataType::MarkPrice,
            },
            MarketData::IndexPrice(price) => Topic {
                instrument: price.instrument,
                market_data_type: MarketDataType::IndexPrice,
            },
            MarketData::Kline(kline) => Topic {
                instrument: kline.instrument,
                market_data_type: MarketDataType::Kline,
            },
        }
    }
}
