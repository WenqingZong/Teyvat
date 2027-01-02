use std::num::NonZeroU64;

use crate::types::{FixedDecimal, Instrument, LatencyMetric};

/// The number of levels kept on each side; strategies need only the top of the book.
pub const ORDER_BOOK_DEPTH: u8 = 10;

#[repr(C)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PriceLevel {
    pub price: FixedDecimal,
    pub size: FixedDecimal,
}

impl PriceLevel {
    pub const EMPTY: Self = Self {
        price: FixedDecimal::ZERO,
        size: FixedDecimal::ZERO,
    };
}

/// Venues send each level as a positional `(price, size)` pair.
impl From<(FixedDecimal, FixedDecimal)> for PriceLevel {
    fn from((price, size): (FixedDecimal, FixedDecimal)) -> Self {
        Self { price, size }
    }
}

/// The top `ORDER_BOOK_DEPTH` levels of each side at one moment. Only the first `bid_count` and
/// `ask_count` entries are valid; level 0 is the best price, bids descend and asks ascend.
///
/// This is the wire message; a connector's local book is reduced to it just before publishing.
#[repr(C)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct OrderBook {
    pub instrument: Instrument,
    /// The venue's event time; `None` for an initial REST snapshot.
    pub exchange_time_nanoseconds: Option<NonZeroU64>,
    pub latency_metric: LatencyMetric,
    /// Valid entries are `bid_levels[..bid_count]`, best bid first.
    pub bid_levels: [PriceLevel; ORDER_BOOK_DEPTH as usize],
    /// Valid entries are `ask_levels[..ask_count]`, best ask first.
    pub ask_levels: [PriceLevel; ORDER_BOOK_DEPTH as usize],
    pub bid_count: u8,
    pub ask_count: u8,
    /// Last applied venue update id.
    pub sequence: u64,
}

impl OrderBook {
    pub fn bids(&self) -> &[PriceLevel] {
        &self.bid_levels[..usize::from(self.bid_count)]
    }

    pub fn asks(&self) -> &[PriceLevel] {
        &self.ask_levels[..usize::from(self.ask_count)]
    }
}
