use std::num::NonZeroU64;

use rkyv::{Archive, Deserialize, Serialize};
use rust_decimal::Decimal;

use crate::types::rkyv_decimal::RkyvDecimal;
use crate::types::{Instrument, LatencyMetric};

/// A mark price or index price at one moment. The type has no sequence, so strategies order these
/// by `exchange_time_nanoseconds` or their own time window.
#[derive(Archive, Clone, Copy, Debug, Deserialize, Serialize)]
pub struct Price {
    pub instrument: Instrument,
    /// The venue's event time for this price.
    pub exchange_time_nanoseconds: NonZeroU64,
    pub latency_metric: LatencyMetric,
    #[rkyv(with = RkyvDecimal)]
    pub price: Decimal,
}
