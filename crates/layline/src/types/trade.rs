use std::num::NonZeroU64;

use crate::types::{FixedDecimal, Instrument, LatencyMetric, Side};

#[repr(C)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Trade {
    pub instrument: Instrument,
    pub exchange_time_nanoseconds: Option<NonZeroU64>,
    pub latency_metric: LatencyMetric,
    pub price: FixedDecimal,
    pub size: FixedDecimal,
    pub taker_side: Side,
    pub sequence: u64,
}
