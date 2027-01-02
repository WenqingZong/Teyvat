//! The Binance APIs and hardcoded order rate limits for the strategy's private streams and
//! order entry sessions.

use std::time::Duration;

use crate::order_rate_limit::{BucketCost, MarketOrderRateLimiter};
use leyline::rate_limit::{FixedWindow, RequestWeight};
use leyline::types::{ConnectedApi, UnderlyingType};

const TEN_SECONDS: Duration = Duration::from_secs(10);
const ONE_MINUTE: Duration = Duration::from_secs(60);

// Documented high-frequency fixed-window order limits (minute and sub-minute; daily caps are
// omitted). Each `FixedWindow` keeps 95% of the documented capacity as a safety margin.
// Spot WS API (`ws-api.binance.com` / `demo-ws-api.binance.com`):
//   - ORDERS: 100 / 10s (order.place = 1, order.cancelReplace = 1, order.cancel = 0)
//   - REQUEST_WEIGHT: 6000 / 1m (order.place = 1, order.cancelReplace = 1, order.cancel = 1)
// USDⓈ-M Futures WS API (`ws-fapi.binance.com` / `testnet.binancefuture.com`):
//   - ORDERS: 300 / 10s and 1200 / 1m (order.place = 1, order.modify = 1, order.cancel = 0)
//   - REQUEST_WEIGHT: 2400 / 1m (order.place = 0, order.modify = 1, order.cancel = 1)
const SPOT_ORDERS_PER_TEN_SECONDS: u32 = 100;
const SPOT_REQUEST_WEIGHT_PER_MINUTE: u32 = 6000;
const FUTURES_ORDERS_PER_TEN_SECONDS: u32 = 300;
const FUTURES_ORDERS_PER_MINUTE: u32 = 1200;
const FUTURES_REQUEST_WEIGHT_PER_MINUTE: u32 = 2400;
const UNIT_WEIGHT: RequestWeight = weight(1);

pub(super) const SPOT_WS_API_LIVE: &str = "wss://ws-api.binance.com:443/ws-api/v3";
pub(super) const SPOT_WS_API_DEMO: &str = "wss://demo-ws-api.binance.com/ws-api/v3";
pub(super) const FUTURES_WS_API_LIVE: &str = "wss://ws-fapi.binance.com/ws-fapi/v1";
pub(super) const FUTURES_WS_API_DEMO: &str = "wss://testnet.binancefuture.com/ws-fapi/v1";
pub(super) const FUTURES_STREAM_LIVE: &str = "wss://fstream.binance.com/private/ws/";
pub(super) const FUTURES_STREAM_DEMO: &str = "wss://demo-fstream.binance.com/private/ws/";
pub(super) const FUTURES_LISTEN_KEY_LIVE: &str = "https://fapi.binance.com/fapi/v1/listenKey";
pub(super) const FUTURES_LISTEN_KEY_DEMO: &str = "https://demo-fapi.binance.com/fapi/v1/listenKey";
const SPOT_WS_API_DOC: &str = "https://developers.binance.com/en/docs/catalog/core-trading-spot-trading/api/ws-api/account#account-status";
const FUTURES_USER_DATA_DOC: &str = "https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/user-data-streams";

/// The WebSocket API endpoint for `underlying_type`, live or demo.
pub(super) fn ws_api_url(underlying_type: UnderlyingType, demo: bool) -> &'static str {
    match (underlying_type, demo) {
        (UnderlyingType::Spot, true) => SPOT_WS_API_DEMO,
        (UnderlyingType::Spot, false) => SPOT_WS_API_LIVE,
        (UnderlyingType::Perpetual, true) => FUTURES_WS_API_DEMO,
        (UnderlyingType::Perpetual, false) => FUTURES_WS_API_LIVE,
    }
}

/// Hardcoded fixed-window order rate limiter for one Binance market slice.
pub(crate) fn order_rate_limiter(underlying_type: UnderlyingType) -> MarketOrderRateLimiter {
    match underlying_type {
        UnderlyingType::Spot => {
            const ORDERS_TEN_SECONDS_INDEX: usize = 0;
            const REQUEST_WEIGHT_MINUTE_INDEX: usize = 1;
            let orders_ten_seconds = BucketCost {
                bucket_index: ORDERS_TEN_SECONDS_INDEX,
                weight: UNIT_WEIGHT,
            };
            let request_weight_minute = BucketCost {
                bucket_index: REQUEST_WEIGHT_MINUTE_INDEX,
                weight: UNIT_WEIGHT,
            };
            MarketOrderRateLimiter::new(
                vec![
                    FixedWindow::new(weight(SPOT_ORDERS_PER_TEN_SECONDS), TEN_SECONDS),
                    FixedWindow::new(weight(SPOT_REQUEST_WEIGHT_PER_MINUTE), ONE_MINUTE),
                ],
                vec![orders_ten_seconds, request_weight_minute],
                vec![orders_ten_seconds, request_weight_minute],
                vec![request_weight_minute],
            )
        }
        UnderlyingType::Perpetual => {
            const ORDERS_TEN_SECONDS_INDEX: usize = 0;
            const ORDERS_MINUTE_INDEX: usize = 1;
            const REQUEST_WEIGHT_MINUTE_INDEX: usize = 2;
            let orders_ten_seconds = BucketCost {
                bucket_index: ORDERS_TEN_SECONDS_INDEX,
                weight: UNIT_WEIGHT,
            };
            let orders_minute = BucketCost {
                bucket_index: ORDERS_MINUTE_INDEX,
                weight: UNIT_WEIGHT,
            };
            let request_weight_minute = BucketCost {
                bucket_index: REQUEST_WEIGHT_MINUTE_INDEX,
                weight: UNIT_WEIGHT,
            };
            MarketOrderRateLimiter::new(
                vec![
                    FixedWindow::new(weight(FUTURES_ORDERS_PER_TEN_SECONDS), TEN_SECONDS),
                    FixedWindow::new(weight(FUTURES_ORDERS_PER_MINUTE), ONE_MINUTE),
                    FixedWindow::new(weight(FUTURES_REQUEST_WEIGHT_PER_MINUTE), ONE_MINUTE),
                ],
                vec![orders_ten_seconds, orders_minute],
                vec![orders_ten_seconds, orders_minute, request_weight_minute],
                vec![request_weight_minute],
            )
        }
    }
}

const fn weight(value: u32) -> RequestWeight {
    match RequestWeight::new(value) {
        Some(weight) => weight,
        None => panic!("a request weight is not zero"),
    }
}

pub(crate) const CONNECTED_APIS: &[ConnectedApi] = &[
    ConnectedApi {
        description: "USDⓈ-M futures order entry WebSocket API, live",
        api: FUTURES_WS_API_LIVE,
        doc: FUTURES_USER_DATA_DOC,
    },
    ConnectedApi {
        description: "USDⓈ-M futures order entry WebSocket API, demo",
        api: FUTURES_WS_API_DEMO,
        doc: FUTURES_USER_DATA_DOC,
    },
    ConnectedApi {
        description: "Spot order entry and user data WebSocket API, live",
        api: SPOT_WS_API_LIVE,
        doc: SPOT_WS_API_DOC,
    },
    ConnectedApi {
        description: "Spot order entry and user data WebSocket API, demo",
        api: SPOT_WS_API_DEMO,
        doc: SPOT_WS_API_DOC,
    },
    ConnectedApi {
        description: "USDⓈ-M futures user data WebSocket stream, live",
        api: "wss://fstream.binance.com/private/ws/<listenKey>",
        doc: FUTURES_USER_DATA_DOC,
    },
    ConnectedApi {
        description: "USDⓈ-M futures user data WebSocket stream, demo",
        api: "wss://demo-fstream.binance.com/private/ws/<listenKey>",
        doc: FUTURES_USER_DATA_DOC,
    },
    ConnectedApi {
        description: "USDⓈ-M futures listenKey creation and renewal, live",
        api: FUTURES_LISTEN_KEY_LIVE,
        doc: FUTURES_USER_DATA_DOC,
    },
    ConnectedApi {
        description: "USDⓈ-M futures listenKey creation and renewal, demo",
        api: FUTURES_LISTEN_KEY_DEMO,
        doc: FUTURES_USER_DATA_DOC,
    },
];

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::*;
    use crate::order_request::RequestKind;

    #[test]
    fn every_connected_api_has_a_doc_link_and_the_streams_are_listed() {
        assert!(
            CONNECTED_APIS
                .iter()
                .all(|api| api.doc.starts_with("https://") && !api.description.is_empty())
        );
        assert!(CONNECTED_APIS.iter().any(|api| api.api == SPOT_WS_API_LIVE));
        assert!(
            CONNECTED_APIS
                .iter()
                .any(|api| api.api == FUTURES_LISTEN_KEY_LIVE)
        );
    }

    #[test]
    fn spot_order_rate_limiter_enforces_orders_limit_without_blocking_cancel() {
        let mut limiter = order_rate_limiter(UnderlyingType::Spot);
        let now = Instant::now();
        // 95% of 100 orders / 10s = 95 orders.
        for _ in 0..95 {
            assert_eq!(Ok(()), limiter.try_acquire_at(RequestKind::Place, now));
        }
        let retry_after = limiter
            .try_acquire_at(RequestKind::Place, now)
            .expect_err("96th spot place in 10s exceeds the 95% safety capacity");
        assert!(retry_after > now);
        assert!(retry_after <= now + TEN_SECONDS);
        assert_eq!(
            Err(retry_after),
            limiter.try_acquire_at(RequestKind::Place, retry_after - Duration::from_nanos(1))
        );

        // Cancel only spends REQUEST_WEIGHT (5700/min), never ORDERS.
        assert_eq!(Ok(()), limiter.try_acquire_at(RequestKind::Cancel, now));
        assert_eq!(
            Ok(()),
            limiter.try_acquire_at(RequestKind::Place, retry_after)
        );
    }

    #[test]
    fn futures_order_rate_limiter_enforces_10s_and_1m_order_windows_and_isolates_cancel() {
        let mut limiter = order_rate_limiter(UnderlyingType::Perpetual);
        // 95% of 300 orders / 10s = 285 orders; 95% of 1200 / 1m = 1140 orders (= 4 * 285).
        // Stepping across at most 10 ten-second slices is guaranteed to saturate a full minute from
        // its start boundary, where the 4th slice fills both the 10s and 1m ORDERS windows and
        // reports the later 1m reset (> cursor + 10s).
        let mut cursor = Instant::now();
        let mut minute_retry_after_option = None;
        for _ in 0..10 {
            for _ in 0..285 {
                assert_eq!(Ok(()), limiter.try_acquire_at(RequestKind::Place, cursor));
            }
            let retry_after = limiter
                .try_acquire_at(RequestKind::Place, cursor)
                .expect_err("286th futures place in 10s exceeds capacity");
            assert!(retry_after > cursor);
            // Cancel uses REQUEST_WEIGHT only and stays unaffected when ORDERS is exhausted.
            assert_eq!(Ok(()), limiter.try_acquire_at(RequestKind::Cancel, cursor));
            if retry_after > cursor + TEN_SECONDS {
                minute_retry_after_option = Some(retry_after);
                break;
            }
            cursor = retry_after;
        }
        let minute_retry_after = minute_retry_after_option
            .expect("saturating four 10s slices inside one minute triggers the 1m ORDERS window");
        assert!(minute_retry_after <= cursor + ONE_MINUTE);
        assert_eq!(
            Err(minute_retry_after),
            limiter.try_acquire_at(
                RequestKind::Place,
                minute_retry_after - Duration::from_nanos(1)
            )
        );
        assert_eq!(
            Ok(()),
            limiter.try_acquire_at(RequestKind::Place, minute_retry_after)
        );
    }
}
