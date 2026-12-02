//! Binance's `klines` REST call: the completed bars a subscribing strategy starts with.

use std::collections::HashSet;
use std::num::NonZeroU64;

use anyhow::{Context, Result};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde::de::IgnoredAny;
use tracing::info;

use super::endpoint::{kline as kline_endpoint, kline_limit};
use super::venue_stream::venue_symbol;
use crate::time::milliseconds_to_nanoseconds;
use layline::rate_limit::FixedWindow;
use layline::rest::RestClient;
use layline::time::get_current_timestamp_nanoseconds;
use layline::types::{Instrument, KLINE_INTERVAL_NANOSECONDS, Kline, LatencyMetric};

const INTERVAL: &str = "5m";

/// A k line's prices and volumes plus its completion flag. Binance sends this as a websocket object
/// with named fields; a REST array holds the same values positionally and has no `x`, so it is
/// adapted by `RawKlineArray` below.
#[derive(Clone, Copy, Deserialize)]
pub(super) struct KlinePayload {
    #[serde(rename = "t")]
    pub(super) open_time_milliseconds: u64,
    #[serde(rename = "o")]
    pub(super) open_price: Decimal,
    #[serde(rename = "h")]
    pub(super) high_price: Decimal,
    #[serde(rename = "l")]
    pub(super) low_price: Decimal,
    #[serde(rename = "c")]
    pub(super) close_price: Decimal,
    #[serde(rename = "v")]
    pub(super) base_volume: Decimal,
    #[serde(rename = "q")]
    pub(super) quote_volume: Decimal,
    #[serde(rename = "x")]
    pub(super) is_closed: bool,
}

/// The positional form of `KlinePayload` in a REST array. Only the values this connector uses are
/// named; the rest are ignored. `From` below is the one place the positions are interpreted, so the
/// tuple never leaves this module.
#[derive(Deserialize)]
struct RawKlineArray(
    u64,
    Decimal,
    Decimal,
    Decimal,
    Decimal,
    Decimal,
    IgnoredAny,
    Decimal,
    IgnoredAny,
    IgnoredAny,
    IgnoredAny,
    IgnoredAny,
);

impl From<RawKlineArray> for KlinePayload {
    fn from(raw_kline: RawKlineArray) -> Self {
        let RawKlineArray(
            open_time_milliseconds,
            open_price,
            high_price,
            low_price,
            close_price,
            base_volume,
            _venue_close_time,
            quote_volume,
            _trade_count,
            _taker_buy_base_volume,
            _taker_buy_quote_volume,
            _ignore,
        ) = raw_kline;
        Self {
            open_time_milliseconds,
            open_price,
            high_price,
            low_price,
            close_price,
            base_volume,
            quote_volume,
            is_closed: false,
        }
    }
}

impl KlinePayload {
    /// The completed wire bar, or `None` while it is still forming. Both paths pass their own
    /// completion decision (the venue's `x`, or a close time compared with now), so the closed check
    /// and the construction exist only once.
    pub(super) fn into_kline(
        self,
        instrument: Instrument,
        exchange_time_nanoseconds: Option<NonZeroU64>,
        latency_metric: LatencyMetric,
        is_closed: bool,
    ) -> Option<Kline> {
        if !is_closed {
            return None;
        }
        let open_time_nanoseconds = round_timestamp_to_interval(self.open_time_milliseconds);
        let close_time_nanoseconds =
            NonZeroU64::new(open_time_nanoseconds.get() + KLINE_INTERVAL_NANOSECONDS)
                .expect("a bar closes after it opens");
        Some(Kline {
            instrument,
            exchange_time_nanoseconds,
            latency_metric,
            open_time_nanoseconds,
            close_time_nanoseconds,
            open_price: self.open_price,
            high_price: self.high_price,
            low_price: self.low_price,
            close_price: self.close_price,
            base_volume: self.base_volume,
            quote_volume: self.quote_volume,
        })
    }
}

/// Fetches the latest 1000 k lines for spot and 1500 for perpetual, the largest batch Binance
/// allows, oldest first per instrument and keeping only the bars that have finished.
pub(crate) async fn fetch_klines(
    rest_client: &RestClient<FixedWindow>,
    demo: bool,
    instruments: &HashSet<Instrument>,
) -> Result<Vec<Kline>> {
    let mut instruments: Vec<Instrument> = instruments.iter().copied().collect();
    instruments.sort_by_cached_key(|instrument| venue_symbol(*instrument));
    let mut klines = Vec::new();
    for instrument in instruments {
        klines.extend(fetch_instrument_klines(rest_client, demo, instrument).await?);
    }
    Ok(klines)
}

async fn fetch_instrument_klines(
    rest_client: &RestClient<FixedWindow>,
    demo: bool,
    instrument: Instrument,
) -> Result<Vec<Kline>> {
    let underlying_type = instrument.underlying_type;
    let endpoint = kline_endpoint(demo, underlying_type);
    let symbol = venue_symbol(instrument);
    let limit = kline_limit(underlying_type);
    let endpoint_url = endpoint.url;
    let url = format!("{endpoint_url}?symbol={symbol}&interval={INTERVAL}&limit={limit}");
    info!("requesting klines: {url}");
    let response = rest_client
        .get(endpoint.host, endpoint.weight, &url)
        .await
        .with_context(|| format!("request to {url} failed"))?;
    let status = response.status();
    info!("{url} answered {status}");
    let raw_klines: Vec<RawKlineArray> = response
        .error_for_status()
        .with_context(|| format!("{url} refused the request"))?
        .json()
        .await
        .with_context(|| format!("{url} returned unexpected JSON"))?;
    let kline_payloads: Vec<KlinePayload> = raw_klines.into_iter().map(Into::into).collect();
    let mut klines = completed_klines(
        instrument,
        kline_payloads,
        get_current_timestamp_nanoseconds(),
    );
    // The venue answers oldest first; sorting makes the ring's history order a property of this
    // code rather than of an answer shape no test can pin down.
    klines.sort_by_key(|kline| kline.open_time_nanoseconds);
    let count = klines.len();
    info!("{url} returned {count} completed bars");
    Ok(klines)
}

/// The bars that have closed by `now_nanoseconds`, stamped as read at that moment: a REST answer
/// carries no event time. The venue's last array is the bar still forming, whose close time is still
/// in the future.
pub(super) fn completed_klines(
    instrument: Instrument,
    raw_klines: Vec<KlinePayload>,
    now_nanoseconds: NonZeroU64,
) -> Vec<Kline> {
    raw_klines
        .into_iter()
        .filter_map(|payload| {
            let open_time_nanoseconds = round_timestamp_to_interval(payload.open_time_milliseconds);
            let close_time_nanoseconds =
                NonZeroU64::new(open_time_nanoseconds.get() + KLINE_INTERVAL_NANOSECONDS)
                    .expect("a bar closes after it opens");
            let is_closed = close_time_nanoseconds <= now_nanoseconds;
            payload.into_kline(
                instrument,
                None,
                LatencyMetric::received(now_nanoseconds),
                is_closed,
            )
        })
        .collect()
}

/// Rounds to the nearest k line interval rather than flooring: a venue timestamp a few hundred
/// milliseconds early would otherwise land on the bar before the one it belongs to.
pub(super) fn round_timestamp_to_interval(open_time_milliseconds: u64) -> NonZeroU64 {
    let open_time_nanoseconds = milliseconds_to_nanoseconds(open_time_milliseconds).get();
    let remainder = open_time_nanoseconds % KLINE_INTERVAL_NANOSECONDS;
    let rounded = if remainder * 2 < KLINE_INTERVAL_NANOSECONDS {
        open_time_nanoseconds - remainder
    } else {
        open_time_nanoseconds + KLINE_INTERVAL_NANOSECONDS - remainder
    };
    NonZeroU64::new(rounded).expect("a bar opens after the epoch")
}

#[cfg(test)]
mod tests {
    use rust_decimal::dec;

    use super::*;
    use layline::types::{Currency, Exchange, UnderlyingType};

    fn instrument() -> Instrument {
        Instrument {
            exchange: Exchange::Binance,
            base: Currency::Btc,
            quote: Currency::Usdt,
            underlying_type: UnderlyingType::Spot,
        }
    }

    /// Two bars, the second one still forming.
    const KLINE_BODY: &str = r#"[
        [1796203200000,"59992.94000000","60002.04000000","59921.66000000","59972.30000000","19.10330000",1796203499999,"1145492.56221740",5957,"10.67047000","639733.36003780","0"],
        [1796203500000,"59972.30000000","59990.00000000","59950.00000000","59980.00000000","1.00000000",1796203799999,"59980.00000000",1,"0.50000000","29990.00000000","0"]
    ]"#;

    fn parsed() -> Vec<KlinePayload> {
        let raw_klines: Vec<RawKlineArray> =
            serde_json::from_str(KLINE_BODY).expect("the captured body parses");
        raw_klines.into_iter().map(Into::into).collect()
    }

    /// Long after both captured bars closed.
    const NOW_NANOSECONDS: NonZeroU64 =
        NonZeroU64::new(1_796_204_000_000_000_000).expect("not zero");

    #[test]
    fn bars_are_read_from_the_captured_body() {
        let raw_klines = parsed();
        assert_eq!(2, raw_klines.len());
        let raw_kline = &raw_klines[0];
        assert_eq!(1_796_203_200_000, raw_kline.open_time_milliseconds);
        assert_eq!(dec!(59992.94), raw_kline.open_price);
        assert_eq!(dec!(60002.04), raw_kline.high_price);
        assert_eq!(dec!(59921.66), raw_kline.low_price);
        assert_eq!(dec!(59972.30), raw_kline.close_price);
        assert_eq!(dec!(19.1033), raw_kline.base_volume);
        assert!(!raw_kline.is_closed);
        assert_eq!(dec!(1145492.5622174), raw_kline.quote_volume);
    }

    #[test]
    fn the_bar_still_forming_is_dropped() {
        // Read while the second captured bar was still forming.
        let forming = completed_klines(
            instrument(),
            parsed(),
            NonZeroU64::new(1_796_203_600_000_000_000).expect("not zero"),
        );
        assert_eq!(1, forming.len());
        assert_eq!(
            1_796_203_200_000_000_000,
            forming[0].open_time_nanoseconds.get()
        );
        assert_eq!(
            2,
            completed_klines(instrument(), parsed(), NOW_NANOSECONDS).len()
        );
    }

    #[test]
    fn a_bar_is_half_open_and_one_interval_long() {
        let klines = completed_klines(instrument(), parsed(), NOW_NANOSECONDS);
        let kline = klines[0];
        assert_eq!(
            NonZeroU64::new(1_796_203_200_000_000_000).expect("not zero"),
            kline.open_time_nanoseconds
        );
        assert_eq!(
            NonZeroU64::new(1_796_203_500_000_000_000).expect("not zero"),
            kline.close_time_nanoseconds
        );
        assert_eq!(None, kline.exchange_time_nanoseconds);
        assert_eq!(dec!(59992.94), kline.open_price);
        assert_eq!(dec!(59972.30), kline.close_price);
        assert_eq!(dec!(19.1033), kline.base_volume);
        assert_eq!(dec!(1145492.5622174), kline.quote_volume);
    }

    #[test]
    fn the_venue_close_time_is_not_stored() {
        // Binance's `T` is a millisecond before the next open; the stored close is exactly the next
        // open, so consecutive bars join on it.
        let klines = completed_klines(instrument(), parsed(), NOW_NANOSECONDS);
        assert_eq!(
            klines[0].close_time_nanoseconds,
            klines[1].open_time_nanoseconds
        );
    }

    #[test]
    fn open_times_round_to_the_nearest_interval() {
        let boundary = 1_796_203_200_000;
        for (milliseconds, expected) in [
            (boundary, 1_796_203_200_000_000_000),
            (boundary + 299_999, 1_796_203_500_000_000_000),
            (boundary + 300_000, 1_796_203_500_000_000_000),
            (boundary - 299_999, 1_796_202_900_000_000_000),
            (boundary - 300_000, 1_796_202_900_000_000_000),
        ] {
            assert_eq!(
                NonZeroU64::new(expected).expect("not zero"),
                round_timestamp_to_interval(milliseconds)
            );
        }
    }

    #[test]
    fn a_websocket_object_is_read_and_keeps_its_closed_flag() {
        let payload: KlinePayload = serde_json::from_str(
            r#"{"t":1796203200000,"o":"1","h":"2","l":"0.5","c":"1.5","v":"3","q":"4","x":true,"T":1}"#,
        )
        .expect("a websocket k line object parses");
        assert!(payload.is_closed);
        assert_eq!(dec!(1.5), payload.close_price);
    }

    #[test]
    fn a_short_array_is_refused() {
        assert!(serde_json::from_str::<RawKlineArray>(r#"[1796203200000,"1"]"#).is_err());
    }
}
