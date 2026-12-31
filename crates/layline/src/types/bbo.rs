use std::num::NonZeroU64;

use crate::types::{FixedDecimal, Instrument, LatencyMetric};

/// Best bid and offer at one moment.
#[repr(C)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Bbo {
    pub instrument: Instrument,
    /// The venue's event time; `None` for data without a venue timestamp.
    pub exchange_time_nanoseconds: Option<NonZeroU64>,
    pub latency_metric: LatencyMetric,
    pub ask_price: FixedDecimal,
    pub ask_size: FixedDecimal,
    pub bid_price: FixedDecimal,
    pub bid_size: FixedDecimal,
    /// Venue sequence number, when the venue provides one for this stream.
    pub sequence: u64,
}
