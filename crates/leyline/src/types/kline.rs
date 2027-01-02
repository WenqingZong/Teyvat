use std::num::NonZeroU64;

use crate::time::{NANOSECONDS_PER_SECOND, SECONDS_PER_MINUTE};
use crate::types::{FixedDecimal, Instrument, LatencyMetric};

/// The one interval this system trades, in minutes; the venue's REST and websocket spellings and
/// the wire interval are all derived from it.
pub const KLINE_INTERVAL_MINUTES: u64 = 5;
pub const KLINE_INTERVAL_NANOSECONDS: u64 =
    KLINE_INTERVAL_MINUTES * SECONDS_PER_MINUTE * NANOSECONDS_PER_SECOND;

/// One completed k line. There is no interval field because `KLINE_INTERVAL_NANOSECONDS` defines it,
/// and a bar on the wire is always finished: the provider drops the bar still being formed. The bar
/// covers `[open_time_nanoseconds, close_time_nanoseconds)`, which is what a strategy joins
/// consecutive bars on; its deduplication key is `open_time_nanoseconds`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Kline {
    pub instrument: Instrument,
    /// The venue's event time: when the venue finished the bar. A bar fetched over REST has none,
    /// since the venue reports no time for it.
    pub exchange_time_nanoseconds: Option<NonZeroU64>,
    pub latency_metric: LatencyMetric,
    /// Inclusive start of the bar; this is the deduplication key.
    pub open_time_nanoseconds: NonZeroU64,
    /// Exclusive end of the bar; `close = open + KLINE_INTERVAL_NANOSECONDS`.
    pub close_time_nanoseconds: NonZeroU64,
    pub open_price: FixedDecimal,
    pub high_price: FixedDecimal,
    pub low_price: FixedDecimal,
    pub close_price: FixedDecimal,
    pub base_volume: FixedDecimal,
    pub quote_volume: FixedDecimal,
}
