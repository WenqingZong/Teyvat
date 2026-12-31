use std::num::NonZeroU64;

use crate::types::{FixedDecimal, Instrument, LatencyMetric, Side};

/// One fill, or one aggregate fill when carried by [`MarketData::AggregateTrade`](crate::types::MarketData::AggregateTrade).
#[repr(C)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Trade {
    pub instrument: Instrument,
    /// The venue's event time; `None` for data without a venue timestamp.
    pub exchange_time_nanoseconds: Option<NonZeroU64>,
    pub latency_metric: LatencyMetric,
    pub price: FixedDecimal,
    pub size: FixedDecimal,
    /// The aggressor's side.
    pub taker_side: Side,
    /// Venue trade or aggregate id.
    pub sequence: u64,
}
