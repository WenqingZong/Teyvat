//! Binance's `klines` REST call: the completed bars a strategy can request as history.

use std::collections::{HashMap, HashSet};
use std::num::NonZeroU64;

use anyhow::{Context, Result};
use futures::stream::{self, StreamExt};
use serde::Deserialize;
use serde::de::IgnoredAny;
use tracing::{info, warn};
use url::Url;

use super::endpoint::{kline as kline_endpoint, kline_limit};
use super::venue_stream::venue_symbol;
use layline::rate_limit::RateLimiter;
use layline::rest::RestClient;
use layline::time::{
    get_current_timestamp_nanoseconds, get_monotonic_timestamp_nanoseconds,
    milliseconds_to_nanoseconds,
};
use layline::types::{
    FixedDecimal, Instrument, KLINE_INTERVAL_MINUTES, KLINE_INTERVAL_NANOSECONDS, Kline,
    LatencyMetric,
};

/// How many history requests may be in flight at once. The host rate limit still controls the total
/// spend; this only keeps a large subscription from serializing hundreds of round trips.
const HISTORY_FETCH_CONCURRENCY: usize = 20;

/// A k line's prices and volumes. Binance sends this as a websocket object with named fields; a REST
/// array holds the same values positionally but has no `x` and is adapted by `RawKlineArray` below.
#[derive(Clone, Copy, Deserialize)]
pub(super) struct KlinePayload {
    #[serde(rename = "t")]
    open_time_milliseconds: u64,
    #[serde(rename = "o")]
    open_price: FixedDecimal,
    #[serde(rename = "h")]
    high_price: FixedDecimal,
    #[serde(rename = "l")]
    low_price: FixedDecimal,
    #[serde(rename = "c")]
    close_price: FixedDecimal,
    #[serde(rename = "v")]
    base_volume: FixedDecimal,
    #[serde(rename = "q")]
    quote_volume: FixedDecimal,
    /// The venue's close time, one millisecond before the next open; `into_kline` checks that it
    /// aligns to exactly one interval after the open.
    #[serde(rename = "T")]
    close_time_milliseconds: u64,
}

/// A websocket k line: the shared payload plus the venue's completion flag, which only the
/// websocket sends.
#[derive(Deserialize)]
pub(super) struct WsKlineMessage {
    #[serde(flatten)]
    pub(super) payload: KlinePayload,
    #[serde(rename = "x")]
    pub(super) is_closed: bool,
}

/// The positional form of `KlinePayload` in a REST array. Only the values this connector uses are
/// named; the rest are ignored. `From` below is the one place the positions are interpreted, so the
/// tuple never leaves this module.
#[derive(Deserialize)]
struct RawKlineArray(
    u64,
    FixedDecimal,
    FixedDecimal,
    FixedDecimal,
    FixedDecimal,
    FixedDecimal,
    u64,
    FixedDecimal,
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
            close_time_milliseconds,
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
            close_time_milliseconds,
        }
    }
}

impl KlinePayload {
    /// Converts a completed bar onto the half-open `[open, close)` interval grid.
    ///
    /// Binance's `T` is one millisecond before the next open, so a regular bar has
    /// `open % interval == 0` and `(T + 1ms) == open + interval`. Irregular partial bars emitted
    /// around exchange maintenance are skipped with a warning rather than rounded or panicked on.
    pub(super) fn into_kline(
        self,
        instrument: Instrument,
        exchange_time_nanoseconds: Option<NonZeroU64>,
        latency_metric: LatencyMetric,
    ) -> Option<Kline> {
        let open_time_nanoseconds = milliseconds_to_nanoseconds(self.open_time_milliseconds);
        let close_time_nanoseconds = self
            .close_time_milliseconds
            .checked_add(1)
            .map(milliseconds_to_nanoseconds);
        let Some(close_time_nanoseconds) = close_time_nanoseconds else {
            let close_ms = self.close_time_milliseconds;
            warn!("skipping {instrument} kline with overflowing close time {close_ms} ms");
            return None;
        };
        if !open_time_nanoseconds
            .get()
            .is_multiple_of(KLINE_INTERVAL_NANOSECONDS)
            || close_time_nanoseconds.get()
                != open_time_nanoseconds
                    .get()
                    .saturating_add(KLINE_INTERVAL_NANOSECONDS)
        {
            let open_ms = self.open_time_milliseconds;
            let close_ms = self.close_time_milliseconds;
            warn!(
                "skipping irregular {instrument} kline bar (open={open_ms} ms, close={close_ms} ms)"
            );
            return None;
        }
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
/// allows, oldest first per instrument. The bar still forming is dropped from every answer. One
/// instrument's failure is reported in its own entry so the other instruments of the request still
/// answer with history.
///
/// `R` is generic only because `exchanges/mod.rs` dispatches over `R: RateLimiter` and Rust
/// requires the whole call chain to take the same type; Binance calls always arrive with
/// `RestClient<FixedWindow>`.
pub(crate) async fn fetch_klines<R: RateLimiter>(
    rest_client: &RestClient<R>,
    demo: bool,
    instruments: &HashSet<Instrument>,
) -> HashMap<Instrument, Result<Vec<Kline>, String>> {
    let mut instruments: Vec<Instrument> = instruments.iter().copied().collect();
    instruments.sort_by_cached_key(|instrument| venue_symbol(*instrument));
    stream::iter(instruments)
        .map(|instrument| async move {
            let result = fetch_instrument_klines(rest_client, demo, instrument)
                .await
                .map_err(|error| format!("{error:#}"));
            (instrument, result)
        })
        .buffer_unordered(HISTORY_FETCH_CONCURRENCY)
        .collect()
        .await
}

async fn fetch_instrument_klines<R: RateLimiter>(
    rest_client: &RestClient<R>,
    demo: bool,
    instrument: Instrument,
) -> Result<Vec<Kline>> {
    let underlying_type = instrument.underlying_type;
    let endpoint = kline_endpoint(demo, underlying_type);
    let symbol = venue_symbol(instrument);
    let limit = kline_limit(underlying_type);
    let mut url = Url::parse(endpoint.url).expect("the kline URLs are valid");
    let interval = format!("{KLINE_INTERVAL_MINUTES}m");
    url.query_pairs_mut()
        .append_pair("symbol", &symbol)
        .append_pair("interval", &interval)
        .append_pair("limit", &limit.to_string());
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
    let received_wall_time_nanoseconds = get_current_timestamp_nanoseconds();
    let latency_metric = LatencyMetric::new_with_wall_time(
        received_wall_time_nanoseconds,
        get_monotonic_timestamp_nanoseconds(),
    );
    let mut klines = history_klines(
        instrument,
        kline_payloads,
        received_wall_time_nanoseconds,
        latency_metric,
    );
    // The venue answers oldest first; sorting makes the ring's history order a property of this
    // code rather than of an answer shape no test can pin down.
    klines.sort_by_key(|kline| kline.open_time_nanoseconds);
    let count = klines.len();
    info!("{url} returned {count} completed bars");
    Ok(klines)
}

/// The finished bars of a REST answer. The venue normally ends with the bar still forming, which is
/// dropped; when the instrument has not traded in the current interval, the venue may have no
/// forming bar and the last array is already closed, so it is kept. The response arrival time is
/// the boundary: a bar whose close is still in the future is forming.
fn history_klines(
    instrument: Instrument,
    kline_payloads: Vec<KlinePayload>,
    received_at_nanoseconds: NonZeroU64,
    latency_metric: LatencyMetric,
) -> Vec<Kline> {
    let Some(last_kline) = kline_payloads.last() else {
        return Vec::new();
    };
    let expected_close_time_nanoseconds =
        milliseconds_to_nanoseconds(last_kline.open_time_milliseconds).get()
            + KLINE_INTERVAL_NANOSECONDS;
    let finished_count = if expected_close_time_nanoseconds > received_at_nanoseconds.get() {
        kline_payloads.len() - 1
    } else {
        kline_payloads.len()
    };
    kline_payloads
        .into_iter()
        .take(finished_count)
        .filter_map(|payload| payload.into_kline(instrument, None, latency_metric))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use layline::types::{Currency, Exchange, UnderlyingType};

    fn fixed(text: &str) -> FixedDecimal {
        text.parse().expect("valid test fixed decimal")
    }

    fn instrument() -> Instrument {
        Instrument {
            exchange: Exchange::Binance,
            base: Currency::Btc,
            quote: Currency::Usdt,
            underlying_type: UnderlyingType::Spot,
        }
    }

    /// Two bars, the second one still forming when the venue answered.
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
    /// Inside the second captured bar, before it closes.
    const FORMING_NOW_NANOSECONDS: NonZeroU64 =
        NonZeroU64::new(1_796_203_600_000_000_000).expect("not zero");

    fn history_klines_at(
        kline_payloads: Vec<KlinePayload>,
        received_at_nanoseconds: NonZeroU64,
    ) -> Vec<Kline> {
        let latency_metric =
            LatencyMetric::new_with_wall_time(received_at_nanoseconds, received_at_nanoseconds);
        history_klines(
            instrument(),
            kline_payloads,
            received_at_nanoseconds,
            latency_metric,
        )
    }

    fn history() -> Vec<Kline> {
        history_klines_at(parsed(), FORMING_NOW_NANOSECONDS)
    }

    #[test]
    fn bars_are_read_from_the_captured_body() {
        let raw_klines = parsed();
        assert_eq!(2, raw_klines.len());
        let raw_kline = &raw_klines[0];
        assert_eq!(1_796_203_200_000, raw_kline.open_time_milliseconds);
        assert_eq!(fixed("59992.94"), raw_kline.open_price);
        assert_eq!(fixed("60002.04"), raw_kline.high_price);
        assert_eq!(fixed("59921.66"), raw_kline.low_price);
        assert_eq!(fixed("59972.30"), raw_kline.close_price);
        assert_eq!(fixed("19.1033"), raw_kline.base_volume);
        assert_eq!(fixed("1145492.5622174"), raw_kline.quote_volume);
    }

    #[test]
    fn the_forming_last_bar_is_dropped() {
        let klines = history();
        assert_eq!(1, klines.len());
        assert_eq!(
            NonZeroU64::new(1_796_203_200_000_000_000).expect("not zero"),
            klines[0].open_time_nanoseconds
        );
    }

    #[test]
    fn a_completed_last_bar_is_kept_when_the_venue_has_no_forming_bar() {
        let klines = history_klines_at(parsed(), NOW_NANOSECONDS);
        assert_eq!(2, klines.len());
        assert_eq!(
            NonZeroU64::new(1_796_203_500_000_000_000).expect("not zero"),
            klines[1].open_time_nanoseconds
        );
    }

    #[test]
    fn a_bar_is_half_open_and_one_interval_long() {
        let kline = history()[0];
        assert_eq!(
            NonZeroU64::new(1_796_203_500_000_000_000).expect("not zero"),
            kline.close_time_nanoseconds
        );
        assert_eq!(None, kline.exchange_time_nanoseconds);
        assert_eq!(fixed("59992.94"), kline.open_price);
        assert_eq!(fixed("59972.30"), kline.close_price);
        assert_eq!(fixed("19.1033"), kline.base_volume);
        assert_eq!(fixed("1145492.5622174"), kline.quote_volume);
    }

    #[test]
    fn the_venue_close_time_is_not_stored() {
        // Binance's `T` is a millisecond before the next open; the stored close is exactly the next
        // open, so consecutive bars join on it.
        let kline = history()[0];
        assert_eq!(
            kline.open_time_nanoseconds.get() + KLINE_INTERVAL_NANOSECONDS,
            kline.close_time_nanoseconds.get()
        );
    }

    #[test]
    fn an_empty_klines_answer_returns_empty() {
        assert!(history_klines_at(Vec::new(), NOW_NANOSECONDS).is_empty());
    }

    #[test]
    fn history_klines_keep_the_wall_and_monotonic_times_separate() {
        let received_wall_time_nanoseconds = NOW_NANOSECONDS;
        let monotonic_time_nanoseconds = NonZeroU64::new(1_234).expect("not zero");
        let latency_metric = LatencyMetric::new_with_wall_time(
            received_wall_time_nanoseconds,
            monotonic_time_nanoseconds,
        );
        let klines = history_klines(
            instrument(),
            parsed(),
            received_wall_time_nanoseconds,
            latency_metric,
        );
        assert_eq!(2, klines.len());
        for kline in klines {
            assert_eq!(None, kline.exchange_time_nanoseconds);
            assert_eq!(
                received_wall_time_nanoseconds,
                kline.latency_metric.kernel_receive_wall_time_nanoseconds
            );
            assert_eq!(
                monotonic_time_nanoseconds,
                kline.latency_metric.kernel_receive_time_nanoseconds
            );
        }
    }

    #[test]
    fn an_irregular_maintenance_bar_is_skipped_without_panicking() {
        let mut short_bar = parsed()[0];
        // Simulates a shortened recovery bar after exchange maintenance.
        short_bar.close_time_milliseconds = short_bar.open_time_milliseconds + 120_000 - 1;
        assert!(
            short_bar
                .into_kline(instrument(), None, LatencyMetric::new(NOW_NANOSECONDS))
                .is_none()
        );

        let mut off_grid_bar = parsed()[0];
        off_grid_bar.open_time_milliseconds += 1_000;
        off_grid_bar.close_time_milliseconds += 1_000;
        assert!(
            off_grid_bar
                .into_kline(instrument(), None, LatencyMetric::new(NOW_NANOSECONDS))
                .is_none()
        );
    }

    #[test]
    fn a_websocket_object_is_read_and_keeps_its_closed_flag() {
        let object: WsKlineMessage = serde_json::from_str(
            r#"{"t":1796203200000,"o":"1","h":"2","l":"0.5","c":"1.5","v":"3","q":"4","x":true,"T":1}"#,
        )
        .expect("a websocket k line object parses");
        assert!(object.is_closed);
        assert_eq!(fixed("1.5"), object.payload.close_price);
    }

    #[test]
    fn a_short_array_is_refused() {
        assert!(serde_json::from_str::<RawKlineArray>(r#"[1796203200000,"1"]"#).is_err());
    }
}
