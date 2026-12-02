use std::num::NonZeroU64;

use rkyv::{Archive, Deserialize, Serialize};
use rust_decimal::Decimal;

use crate::types::rkyv_decimal::RkyvDecimal;
use crate::types::{Instrument, LatencyMetric};

/// We only subscribe to 5 min k line currently
pub const KLINE_INTERVAL_NANOSECONDS: u64 = 300_000_000_000;

/// One completed k line. There is no interval field because `KLINE_INTERVAL_NANOSECONDS` defines it,
/// and a bar on the wire is always finished: the provider drops the bar still being formed. The bar
/// covers `[open_time_nanoseconds, close_time_nanoseconds)`, which is what a strategy joins
/// consecutive bars on; its deduplication key is `open_time_nanoseconds`.
#[derive(Archive, Clone, Copy, Debug, Deserialize, Serialize)]
pub struct Kline {
    pub instrument: Instrument,
    /// The venue's event time: when the venue finished the bar. A bar fetched over REST has none,
    /// since the venue reports no time for it.
    pub exchange_time_nanoseconds: Option<NonZeroU64>,
    pub latency_metric: LatencyMetric,
    pub open_time_nanoseconds: NonZeroU64,
    /// Always `open_time_nanoseconds` plus `KLINE_INTERVAL_NANOSECONDS`.
    pub close_time_nanoseconds: NonZeroU64,
    #[rkyv(with = RkyvDecimal)]
    pub open_price: Decimal,
    #[rkyv(with = RkyvDecimal)]
    pub high_price: Decimal,
    #[rkyv(with = RkyvDecimal)]
    pub low_price: Decimal,
    #[rkyv(with = RkyvDecimal)]
    pub close_price: Decimal,
    #[rkyv(with = RkyvDecimal)]
    pub base_volume: Decimal,
    #[rkyv(with = RkyvDecimal)]
    pub quote_volume: Decimal,
}
