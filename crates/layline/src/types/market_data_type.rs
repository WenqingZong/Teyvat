use serde::{Deserialize, Serialize};
use strum::{Display, EnumCount, EnumIter, FromRepr};

/// Serde spelling matches `Display`, so JSON keys read like ring paths.
#[derive(
    Clone,
    Copy,
    Debug,
    Deserialize,
    Display,
    EnumCount,
    EnumIter,
    Eq,
    FromRepr,
    Hash,
    Ord,
    PartialEq,
    PartialOrd,
    Serialize,
)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
#[strum(serialize_all = "SCREAMING_SNAKE_CASE")]
#[repr(u8)]
pub enum MarketDataType {
    Bbo = 1,
    Trade = 2,
    /// Fills merged into one `Trade`: the venue's own aggregate stream as it is, or, where the venue
    /// has none, one taker order's fills merged by the provider at their volume-weighted average price.
    AggregateTrade = 3,
    /// The top `ORDER_BOOK_DEPTH` price levels of each side, as one snapshot.
    OrderBook = 4,
    /// The venue's mark price, which only derivatives have.
    MarkPrice = 5,
    /// The underlying index a mark price is computed from; a spot instrument's index comes from its
    /// perpetual's mark-price stream.
    IndexPrice = 6,
    /// One completed k line; `Kline` defines the interval.
    #[serde(rename = "K_LINE")]
    #[strum(serialize = "K_LINE")]
    Kline = 7,
}

impl MarketDataType {
    /// Deterministic reader poll order: latency-critical top-of-book updates first, low-frequency
    /// bars last.
    pub const fn poll_priority(self) -> usize {
        match self {
            Self::Bbo => 0,
            Self::OrderBook => 1,
            Self::Trade => 2,
            Self::AggregateTrade => 3,
            Self::MarkPrice => 4,
            Self::IndexPrice => 5,
            Self::Kline => 6,
        }
    }

    /// Zero-based dense index (`0..Self::COUNT`), used to index flat per-type tables.
    pub const fn index(self) -> usize {
        (self as usize) - 1
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aggregate_trade_is_spelled_with_an_underscore() {
        assert_eq!(
            "AGGREGATE_TRADE",
            MarketDataType::AggregateTrade.to_string()
        );
        assert_eq!(
            MarketDataType::AggregateTrade,
            serde_json::from_str::<MarketDataType>("\"AGGREGATE_TRADE\"")
                .expect("deserialization is expected to not fail")
        );
    }

    #[test]
    fn prices_are_spelled_with_an_underscore() {
        assert_eq!("MARK_PRICE", MarketDataType::MarkPrice.to_string());
        assert_eq!("INDEX_PRICE", MarketDataType::IndexPrice.to_string());
        assert_eq!(
            MarketDataType::MarkPrice,
            serde_json::from_str::<MarketDataType>("\"MARK_PRICE\"")
                .expect("deserialization is expected to not fail")
        );
        assert_eq!(
            MarketDataType::IndexPrice,
            serde_json::from_str::<MarketDataType>("\"INDEX_PRICE\"")
                .expect("deserialization is expected to not fail")
        );
    }

    #[test]
    fn kline_is_spelled_with_an_underscore() {
        assert_eq!("K_LINE", MarketDataType::Kline.to_string());
        assert_eq!(
            MarketDataType::Kline,
            serde_json::from_str::<MarketDataType>("\"K_LINE\"")
                .expect("deserialization is expected to not fail")
        );
    }

    #[test]
    fn order_book_is_spelled_with_an_underscore() {
        assert_eq!("ORDER_BOOK", MarketDataType::OrderBook.to_string());
        assert_eq!(
            MarketDataType::OrderBook,
            serde_json::from_str::<MarketDataType>("\"ORDER_BOOK\"")
                .expect("deserialization is expected to not fail")
        );
    }
}
