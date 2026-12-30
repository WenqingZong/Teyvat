use std::num::NonZeroU64;

use crate::types::{FixedDecimal, Instrument, LatencyMetric};

#[repr(C)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Bbo {
    pub instrument: Instrument,
    pub exchange_time_nanoseconds: Option<NonZeroU64>,
    pub latency_metric: LatencyMetric,
    pub ask_price: FixedDecimal,
    pub ask_size: FixedDecimal,
    pub bid_price: FixedDecimal,
    pub bid_size: FixedDecimal,
    pub sequence: u64,
}
