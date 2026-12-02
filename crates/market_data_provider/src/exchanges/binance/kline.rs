// AI TODO: As said elsewhere, do not say this is a 5 minute k line in comment everywhere, keep it generic.
//! Binance's `klines` REST call: the completed five-minute bars a subscribing strategy starts with.

use std::collections::HashSet;
use std::num::NonZeroU64;

use anyhow::{Context, Result};
use rust_decimal::Decimal;
use serde::Deserialize;
use tracing::info;

use super::endpoint::{kline as kline_endpoint, kline_limit};
use super::venue_stream::venue_symbol;
use crate::time::milliseconds_to_nanoseconds;
use layline::rate_limit::FixedWindow;
use layline::rest::RestClient;
use layline::time::get_current_timestamp_nanoseconds;
use layline::types::{Instrument, KLINE_INTERVAL_NANOSECONDS, Kline, LatencyMetric};

const INTERVAL: &str = "5m";

/// One array as Binance sends it: twelve fields, of which this connector reads the first nine.
/// `1..=5` are open, high, low, close and volume; `7` and `8` are quote volume and trade count.
// AI TODO: This is a horrible design. In this way you only specify each element's type, but not their symatic meaning.
// A static analysis cannot make sure the second decimal is mapped correctly to high, at least cannot verify this straight forwardly.
// Just use a normal struct with field is good enough.
// AI TODO: Actually, I want to question the neccissary of this RawKline structure. We already have KLinePayload in message.rs, why must we have another
// raw k line structure here?
#[derive(Deserialize)]
pub(super) struct RawKline(
    u64,
    Decimal,
    Decimal,
    Decimal,
    Decimal,
    Decimal,
    u64,
    Decimal,
    u64,
    /// Taker buy base volume, unused.
    Decimal,
    /// Taker buy quote volume, unused.
    Decimal,
    /// The venue's `ignore` field, unused.
    Decimal,
);

// AI TODO: Here, please say we fetch the latest 1000 k lines for spot and 1500 k lines for perp: this is the max number binance api allows for. (Correct me if I'm wrong)
/// Fetches the newest bars Binance keeps for `instruments`, oldest first per instrument, keeping only
/// the bars that have finished.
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
    let raw_klines: Vec<RawKline> = response
        .error_for_status()
        .with_context(|| format!("{url} refused the request"))?
        .json()
        .await
        .with_context(|| format!("{url} returned unexpected JSON"))?;
    let mut klines = completed_klines(instrument, raw_klines, get_current_timestamp_nanoseconds());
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
    raw_klines: Vec<RawKline>,
    now_nanoseconds: NonZeroU64,
) -> Vec<Kline> {
    raw_klines
        .into_iter()
        .filter_map(|raw_kline| {
            let RawKline(
                open_time_milliseconds,
                open_price,
                high_price,
                low_price,
                close_price,
                base_volume,
                venue_close_time_milliseconds,
                quote_volume,
                _trade_count,
                _taker_buy_base_volume,
                _taker_buy_quote_volume,
                _ignore,
            ) = raw_kline;
            if milliseconds_to_nanoseconds(venue_close_time_milliseconds) >= now_nanoseconds {
                return None;
            }
            let open_time_nanoseconds = open_time_nanoseconds(open_time_milliseconds);
            Some(Kline {
                instrument,
                exchange_time_nanoseconds: None,
                latency_metric: LatencyMetric::received(now_nanoseconds),
                open_time_nanoseconds,
                close_time_nanoseconds: NonZeroU64::new(
                    open_time_nanoseconds.get() + KLINE_INTERVAL_NANOSECONDS,
                )
                .expect("a bar closes after it opens"),
                open_price,
                high_price,
                low_price,
                close_price,
                base_volume,
                quote_volume,
            })
        })
        .collect()
}

// AI TODO: rename this function as round_timestamp_to_1s. Do not mention 5 minutes here, just say we round the
// timestamp to the nearest 1s.
/// Rounds to the nearest five-minute boundary rather than flooring: a venue timestamp a few hundred
/// milliseconds early would otherwise land on the bar before the one it belongs to.
pub(super) fn open_time_nanoseconds(open_time_milliseconds: u64) -> NonZeroU64 {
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

    fn parsed() -> Vec<RawKline> {
        serde_json::from_str(KLINE_BODY).expect("the captured body parses")
    }

    /// Long after both captured bars closed.
    const NOW_NANOSECONDS: NonZeroU64 =
        NonZeroU64::new(1_796_204_000_000_000_000).expect("not zero");

    #[test]
    fn bars_are_read_from_the_captured_body() {
        let raw_klines = parsed();
        assert_eq!(2, raw_klines.len());
        assert_eq!(1_796_203_200_000, raw_klines[0].0);
        assert_eq!(dec!(59992.94), raw_klines[0].1);
        assert_eq!(dec!(60002.04), raw_klines[0].2);
        assert_eq!(dec!(59921.66), raw_klines[0].3);
        assert_eq!(dec!(59972.30), raw_klines[0].4);
        assert_eq!(dec!(19.1033), raw_klines[0].5);
        assert_eq!(1_796_203_499_999, raw_klines[0].6);
        assert_eq!(dec!(1145492.5622174), raw_klines[0].7);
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
    fn a_bar_is_half_open_and_five_minutes_long() {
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
    fn open_times_round_to_the_nearest_boundary() {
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
                open_time_nanoseconds(milliseconds)
            );
        }
    }
}
