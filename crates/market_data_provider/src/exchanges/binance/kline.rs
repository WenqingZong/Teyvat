//! Binance's `klines` REST call: the completed bars a subscribing strategy starts with.

use std::collections::{HashMap, HashSet};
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
use layline::types::{
    Instrument, KLINE_INTERVAL_MINUTES, KLINE_INTERVAL_NANOSECONDS, Kline, LatencyMetric,
};

/// A k line's prices and volumes. Binance sends this as a websocket object with named fields; a REST
/// array holds the same values positionally but has no `x` and is adapted by `RawKlineArray` below.
#[derive(Clone, Copy, Deserialize)]
pub(super) struct KlinePayload {
    #[serde(rename = "t")]
    open_time_milliseconds: u64,
    #[serde(rename = "o")]
    open_price: Decimal,
    #[serde(rename = "h")]
    high_price: Decimal,
    #[serde(rename = "l")]
    low_price: Decimal,
    #[serde(rename = "c")]
    close_price: Decimal,
    #[serde(rename = "v")]
    base_volume: Decimal,
    #[serde(rename = "q")]
    quote_volume: Decimal,
}

/// A websocket k line: the shared payload plus the venue's completion flag, which only the
/// websocket sends.
// AI TODO: KlineObject is not a good name. Rename it to WsKlineMessage
#[derive(Deserialize)]
pub(super) struct KlineObject {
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
        }
    }
}

impl KlinePayload {
    /// The wire bar, with both times on the interval grid. A bar reaches this type only once the
    /// venue says it finished.
    pub(super) fn into_kline(
        self,
        instrument: Instrument,
        exchange_time_nanoseconds: Option<NonZeroU64>,
        latency_metric: LatencyMetric,
    ) -> Kline {
        let open_time_nanoseconds = align_to_interval(self.open_time_milliseconds);

        // AI TODO: I think a better solution is, call align to interval on received close time milliseconds as well, then assert the difference between open and close is interval
        let close_time_nanoseconds =
            NonZeroU64::new(open_time_nanoseconds.get() + KLINE_INTERVAL_NANOSECONDS)
                .expect("a bar closes after it opens");
        Kline {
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
        }
    }
}

/// Fetches the latest 1000 k lines for spot and 1500 for perpetual, the largest batch Binance
/// allows, oldest first per instrument. The bar still forming is dropped from every answer.
pub(crate) async fn fetch_klines(
    rest_client: &RestClient<FixedWindow>,
    demo: bool,
    instruments: &HashSet<Instrument>,
) -> Result<HashMap<Instrument, Vec<Kline>>> {
    // AI TODO: here we do a sorting on instruments, I think we can avoid this operation by changing all HashSet<Instrument> to TreeSet<Instrument>
    // this is a huge modification so please do not do it now, first check the repo and reply if you agree with me.
    let mut instruments: Vec<Instrument> = instruments.iter().copied().collect();
    instruments.sort_by_cached_key(|instrument| venue_symbol(*instrument));
    let mut klines_by_instrument = HashMap::new();
    for instrument in instruments {
        let klines = fetch_instrument_klines(rest_client, demo, instrument).await?;
        klines_by_instrument.insert(instrument, klines);
    }
    Ok(klines_by_instrument)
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
    // AI TODO: On a second thought, I still think url::Url is a better type choise here than &str, please modify the same problem for other rest request as well.
    let url =
        format!("{endpoint_url}?symbol={symbol}&interval={KLINE_INTERVAL_MINUTES}m&limit={limit}");
    // AI TODO: here, we can use debug print of Url, this can provide us with better log readability. (avoid long url line)
    // We do not use LogUrl here because LogUrl is used to short Url that we write in toml config file, here, the URL is expected to be long as it contains parameters etc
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
    let mut klines = history_klines(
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

/// The finished bars of a REST answer. The venue's last array is the bar still forming, which the
/// websocket publishes when it closes, so it is dropped instead of being judged by this machine's
/// clock.
pub(super) fn history_klines(
    instrument: Instrument,
    // AI TODO: I don't think we should modify this input, instead of pop, just ignore the last element
    mut kline_payloads: Vec<KlinePayload>,
    received_at_nanoseconds: NonZeroU64,
) -> Vec<Kline> {
    // AI TODO: please add an assert to check the last k line close time is indeed less than open + interval, so we will be notified if our assumption is incorrect
    kline_payloads.pop();
    kline_payloads
        .into_iter()
        .map(|payload| {
            payload.into_kline(
                instrument,
                None,
                LatencyMetric::received(received_at_nanoseconds),
            )
        })
        .collect()
}

/// Snaps a venue timestamp to the nearest k line boundary, so the open and close times both sit on
/// the interval grid even when the venue's millisecond timestamp is slightly early or late.
pub(super) fn align_to_interval(open_time_milliseconds: u64) -> NonZeroU64 {
    let nanoseconds = milliseconds_to_nanoseconds(open_time_milliseconds).get();
    let half_interval = KLINE_INTERVAL_NANOSECONDS / 2;
    let aligned = nanoseconds.saturating_add(half_interval) / KLINE_INTERVAL_NANOSECONDS
        * KLINE_INTERVAL_NANOSECONDS;
    NonZeroU64::new(aligned).expect("a bar opens after the epoch")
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

    fn history() -> Vec<Kline> {
        history_klines(instrument(), parsed(), NOW_NANOSECONDS)
    }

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
        assert_eq!(dec!(1145492.5622174), raw_kline.quote_volume);
    }

    #[test]
    fn the_unfinished_last_bar_is_dropped() {
        let klines = history();
        assert_eq!(1, klines.len());
        assert_eq!(
            NonZeroU64::new(1_796_203_200_000_000_000).expect("not zero"),
            klines[0].open_time_nanoseconds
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
        assert_eq!(dec!(59992.94), kline.open_price);
        assert_eq!(dec!(59972.30), kline.close_price);
        assert_eq!(dec!(19.1033), kline.base_volume);
        assert_eq!(dec!(1145492.5622174), kline.quote_volume);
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
    fn open_times_align_to_the_nearest_interval() {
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
                align_to_interval(milliseconds)
            );
        }
    }

    #[test]
    fn a_websocket_object_is_read_and_keeps_its_closed_flag() {
        let object: KlineObject = serde_json::from_str(
            r#"{"t":1796203200000,"o":"1","h":"2","l":"0.5","c":"1.5","v":"3","q":"4","x":true,"T":1}"#,
        )
        .expect("a websocket k line object parses");
        assert!(object.is_closed);
        assert_eq!(dec!(1.5), object.payload.close_price);
    }

    #[test]
    fn a_short_array_is_refused() {
        assert!(serde_json::from_str::<RawKlineArray>(r#"[1796203200000,"1"]"#).is_err());
    }
}
