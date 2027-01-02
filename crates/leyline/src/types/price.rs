use std::num::NonZeroU64;

use crate::types::{FixedDecimal, Instrument, LatencyMetric};

/// A mark price or index price at one moment. The type has no sequence, so strategies order these
/// by `exchange_time_nanoseconds` or their own time window.
#[repr(C)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Price {
    pub instrument: Instrument,
    /// The venue's event time for this price.
    pub exchange_time_nanoseconds: NonZeroU64,
    pub latency_metric: LatencyMetric,
    pub price: FixedDecimal,
}
