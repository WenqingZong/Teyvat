//! Hardcoded facts about the Binance APIs this connector calls: what each is, where, and its docs.
//! `/connected_apis` serves them so an agent can watch the venue's changelogs; no logic belongs here.

use std::time::Duration;

use strum::{Display, EnumCount, EnumIter, FromRepr};

use layline::rate_limit::{FixedWindow, RequestWeight};
use layline::rest::{Host, HostBudget};
use layline::types::{ConnectedApi, UnderlyingType};

/// One websocket connection each, opened in declaration order.
#[derive(
    Clone, Copy, Debug, Display, EnumCount, EnumIter, Eq, FromRepr, Hash, Ord, PartialEq, PartialOrd,
)]
pub(in crate::exchanges) enum BinanceEndpoint {
    /// Binary spot `@bestBidAsk` and `@trade`; needs a live or demo Ed25519 API key in the `X-MBX-APIKEY` header.
    SpotSbe,
    /// JSON spot `@kline_5m`, which the SBE streams do not carry; no key needed.
    SpotJson,
    /// JSON `/public`: perpetual `@bookTicker` and `@trade`; `/market` carries neither. Futures have no SBE streams.
    FuturesPublic,
    /// JSON `/market`: perpetual `@aggTrade`, which `/public` accepts but never sends.
    FuturesMarket,
}

pub(super) const API_KEY_HEADER: &str = "X-MBX-APIKEY";

const SPOT_SBE_LIVE: &str = "wss://stream-sbe.binance.com:9443/stream";
const SPOT_SBE_DEMO: &str = "wss://demo-stream-sbe.binance.com:9443/stream";
const FUTURES_PUBLIC_LIVE: &str = "wss://fstream.binance.com/public/stream";
const FUTURES_PUBLIC_DEMO: &str = "wss://demo-fstream.binance.com/public/stream";
const FUTURES_MARKET_LIVE: &str = "wss://fstream.binance.com/market/stream";
const FUTURES_MARKET_DEMO: &str = "wss://demo-fstream.binance.com/market/stream";

const SPOT_JSON_LIVE: &str = "wss://stream.binance.com:9443/stream";
const SPOT_JSON_DEMO: &str = "wss://demo-stream.binance.com:9443/stream";
const SPOT_SBE_DOC: &str =
    "https://developers.binance.com/docs/binance-spot-api-docs/sbe-market-data-streams";
const SPOT_JSON_DOC: &str =
    "https://developers.binance.com/docs/binance-spot-api-docs/web-socket-streams";
const FUTURES_DOC: &str = "https://developers.binance.com/docs/derivatives/usds-margined-futures/websocket-market-streams";

// IP-scoped weight limits, as `exchangeInfo` reports them (2026-12-01): `api.binance.com` and
// `demo-api.binance.com` 6000/min, `fapi.binance.com` 2400/min, `demo-fapi.binance.com` 6000/min.
// Spot also allows 300000 raw requests per 5 minutes; this provider stays far below that, so only
// weight is modelled.
// https://github.com/binance/binance-spot-api-docs/blob/master/rest-api.md#ip-limits
pub(super) const SPOT_HOST_LIVE: Host = Host::new("api.binance.com");
pub(super) const SPOT_HOST_DEMO: Host = Host::new("demo-api.binance.com");
pub(super) const FUTURES_HOST_LIVE: Host = Host::new("fapi.binance.com");
pub(super) const FUTURES_HOST_DEMO: Host = Host::new("demo-fapi.binance.com");

const MINUTE: Duration = Duration::from_secs(60);

/// A REST endpoint and the host budget it spends. Weights are read from the venue's REST docs.
pub(super) struct RestEndpoint {
    pub(super) host: Host,
    pub(super) weight: RequestWeight,
    pub(super) url: &'static str,
}

pub(super) const SPOT_EXCHANGE_INFO_LIVE: RestEndpoint = RestEndpoint {
    host: SPOT_HOST_LIVE,
    // 20 with `symbols`, which is how this connector asks.
    weight: weight(20),
    url: "https://api.binance.com/api/v3/exchangeInfo",
};
/// Demo Mode, the same environment as the demo SBE websocket; the Spot testnet is another book.
pub(super) const SPOT_EXCHANGE_INFO_DEMO: RestEndpoint = RestEndpoint {
    host: SPOT_HOST_DEMO,
    weight: weight(20),
    url: "https://demo-api.binance.com/api/v3/exchangeInfo",
};
pub(super) const SPOT_DEPTH_LIVE: RestEndpoint = RestEndpoint {
    host: SPOT_HOST_LIVE,
    // 50 at the 1000 levels this connector asks for, keeping 100+ symbols under 6000/min at startup.
    weight: weight(50),
    url: "https://api.binance.com/api/v3/depth",
};
pub(super) const SPOT_DEPTH_DEMO: RestEndpoint = RestEndpoint {
    host: SPOT_HOST_DEMO,
    weight: weight(50),
    url: "https://demo-api.binance.com/api/v3/depth",
};
pub(super) const FUTURES_EXCHANGE_INFO_LIVE: RestEndpoint = RestEndpoint {
    host: FUTURES_HOST_LIVE,
    // 1: the futures endpoint has no symbol filter, so the whole list is one cheap answer.
    weight: weight(1),
    url: "https://fapi.binance.com/fapi/v1/exchangeInfo",
};
pub(super) const SPOT_KLINES_LIVE: RestEndpoint = RestEndpoint {
    host: SPOT_HOST_LIVE,
    // 2 at the 1000 bars this connector asks for.
    weight: weight(2),
    url: "https://api.binance.com/api/v3/klines",
};
pub(super) const SPOT_KLINES_DEMO: RestEndpoint = RestEndpoint {
    host: SPOT_HOST_DEMO,
    // 2 at the 1000 bars this connector asks for.
    weight: weight(2),
    url: "https://demo-api.binance.com/api/v3/klines",
};
pub(super) const FUTURES_KLINES_LIVE: RestEndpoint = RestEndpoint {
    host: FUTURES_HOST_LIVE,
    // 10 at the 1500 bars this connector asks for (5 at 1000, 2 at 500).
    weight: weight(10),
    url: "https://fapi.binance.com/fapi/v1/klines",
};
pub(super) const FUTURES_KLINES_DEMO: RestEndpoint = RestEndpoint {
    host: FUTURES_HOST_DEMO,
    // 10 at the 1500 bars this connector asks for (5 at 1000, 2 at 500).
    weight: weight(10),
    url: "https://demo-fapi.binance.com/fapi/v1/klines",
};
pub(super) const FUTURES_EXCHANGE_INFO_DEMO: RestEndpoint = RestEndpoint {
    host: FUTURES_HOST_DEMO,
    weight: weight(1),
    url: "https://demo-fapi.binance.com/fapi/v1/exchangeInfo",
};

const SPOT_DEPTH_DOC: &str = "https://developers.binance.com/en/docs/catalog/core-trading-spot-trading/api/rest-api/market#depth";
const SPOT_EXCHANGE_INFO_DOC: &str = "https://developers.binance.com/en/docs/catalog/core-trading-spot-trading/api/rest-api/general#exchange-info";
const SPOT_KLINES_DOC: &str = "https://developers.binance.com/en/docs/catalog/core-trading-spot-trading/api/rest-api/market#klinecandlestick-data";
const FUTURES_KLINES_DOC: &str = "https://developers.binance.com/docs/derivatives/usds-margined-futures/market-data/rest-api/Kline-Candlestick-Data";
const FUTURES_EXCHANGE_INFO_DOC: &str = "https://developers.binance.com/docs/derivatives/usds-margined-futures/market-data/rest-api/Exchange-Information";

/// The documented weight limits, one fixed window per host of the window the venue documents; all
/// four Binance hosts count per minute.
pub(crate) fn host_budgets() -> Vec<HostBudget<FixedWindow>> {
    [
        (SPOT_HOST_LIVE, 6000),
        (SPOT_HOST_DEMO, 6000),
        (FUTURES_HOST_LIVE, 2400),
        (FUTURES_HOST_DEMO, 6000),
    ]
    .into_iter()
    .map(|(host, capacity)| HostBudget {
        host,
        limiter: FixedWindow::new(weight(capacity), MINUTE),
    })
    .collect()
}

pub(super) fn exchange_info(demo: bool, underlying_type: UnderlyingType) -> &'static RestEndpoint {
    match (demo, underlying_type) {
        (true, UnderlyingType::Spot) => &SPOT_EXCHANGE_INFO_DEMO,
        (false, UnderlyingType::Spot) => &SPOT_EXCHANGE_INFO_LIVE,
        (true, UnderlyingType::Perpetual) => &FUTURES_EXCHANGE_INFO_DEMO,
        (false, UnderlyingType::Perpetual) => &FUTURES_EXCHANGE_INFO_LIVE,
    }
}

pub(super) fn kline(demo: bool, underlying_type: UnderlyingType) -> &'static RestEndpoint {
    match (demo, underlying_type) {
        (true, UnderlyingType::Spot) => &SPOT_KLINES_DEMO,
        (false, UnderlyingType::Spot) => &SPOT_KLINES_LIVE,
        (true, UnderlyingType::Perpetual) => &FUTURES_KLINES_DEMO,
        (false, UnderlyingType::Perpetual) => &FUTURES_KLINES_LIVE,
    }
}

/// The venue's whole batch limit: a history request takes what one call returns rather than paginating.
pub(super) fn kline_limit(underlying_type: UnderlyingType) -> u32 {
    match underlying_type {
        UnderlyingType::Spot => 1000,
        UnderlyingType::Perpetual => 1500,
    }
}

pub(super) fn spot_depth(demo: bool) -> &'static RestEndpoint {
    if demo {
        &SPOT_DEPTH_DEMO
    } else {
        &SPOT_DEPTH_LIVE
    }
}

const fn weight(value: u32) -> RequestWeight {
    match RequestWeight::new(value) {
        Some(weight) => weight,
        None => panic!("a request weight is not zero"),
    }
}

impl BinanceEndpoint {
    /// Position in declaration order, which indexes per-endpoint arrays.
    pub(super) fn index(self) -> usize {
        self as usize
    }

    pub(super) fn url(self, demo: bool) -> &'static str {
        match (self, demo) {
            (Self::SpotSbe, false) => SPOT_SBE_LIVE,
            (Self::SpotSbe, true) => SPOT_SBE_DEMO,
            (Self::SpotJson, false) => SPOT_JSON_LIVE,
            (Self::SpotJson, true) => SPOT_JSON_DEMO,
            (Self::FuturesPublic, false) => FUTURES_PUBLIC_LIVE,
            (Self::FuturesPublic, true) => FUTURES_PUBLIC_DEMO,
            (Self::FuturesMarket, false) => FUTURES_MARKET_LIVE,
            (Self::FuturesMarket, true) => FUTURES_MARKET_DEMO,
        }
    }

    /// Maximum streams Binance allows on a single WebSocket connection (1024 on both Spot and USDⓈ-M Futures).
    pub(super) fn max_streams_per_connection(self) -> usize {
        match self {
            Self::SpotSbe | Self::SpotJson | Self::FuturesPublic | Self::FuturesMarket => 1024,
        }
    }

    /// Minimum spacing between outbound control frames on one connection: Binance allows 5/s on
    /// Spot (spaced at 250 ms = 4/s) and 10/s on Futures (spaced at 150 ms = ~6.6/s).
    pub(super) fn min_request_interval(self) -> Duration {
        match self {
            Self::SpotSbe | Self::SpotJson => Duration::from_millis(250),
            Self::FuturesPublic | Self::FuturesMarket => Duration::from_millis(150),
        }
    }
}

pub(super) const CONNECTED_APIS: &[ConnectedApi] = &[
    ConnectedApi {
        description: "Spot SBE market data websocket, live, API key required",
        api: SPOT_SBE_LIVE,
        doc: SPOT_SBE_DOC,
    },
    ConnectedApi {
        description: "Spot SBE market data websocket, demo, API key required",
        api: SPOT_SBE_DEMO,
        doc: SPOT_SBE_DOC,
    },
    ConnectedApi {
        description: "Spot JSON market data websocket, live",
        api: SPOT_JSON_LIVE,
        doc: SPOT_JSON_DOC,
    },
    ConnectedApi {
        description: "Spot JSON market data websocket, demo",
        api: SPOT_JSON_DEMO,
        doc: SPOT_JSON_DOC,
    },
    ConnectedApi {
        description: "USDⓈ-M futures public market data websocket, live",
        api: FUTURES_PUBLIC_LIVE,
        doc: FUTURES_DOC,
    },
    ConnectedApi {
        description: "USDⓈ-M futures public market data websocket, demo",
        api: FUTURES_PUBLIC_DEMO,
        doc: FUTURES_DOC,
    },
    ConnectedApi {
        description: "USDⓈ-M futures market data websocket, live",
        api: FUTURES_MARKET_LIVE,
        doc: FUTURES_DOC,
    },
    ConnectedApi {
        description: "USDⓈ-M futures market data websocket, demo",
        api: FUTURES_MARKET_DEMO,
        doc: FUTURES_DOC,
    },
    ConnectedApi {
        description: "Spot exchange information, live",
        api: SPOT_EXCHANGE_INFO_LIVE.url,
        doc: SPOT_EXCHANGE_INFO_DOC,
    },
    ConnectedApi {
        description: "Spot exchange information, demo",
        api: SPOT_EXCHANGE_INFO_DEMO.url,
        doc: SPOT_EXCHANGE_INFO_DOC,
    },
    ConnectedApi {
        description: "Spot order book snapshot, live",
        api: SPOT_DEPTH_LIVE.url,
        doc: SPOT_DEPTH_DOC,
    },
    ConnectedApi {
        description: "Spot order book snapshot, demo",
        api: SPOT_DEPTH_DEMO.url,
        doc: SPOT_DEPTH_DOC,
    },
    ConnectedApi {
        description: "USDⓈ-M futures exchange information, live",
        api: FUTURES_EXCHANGE_INFO_LIVE.url,
        doc: FUTURES_EXCHANGE_INFO_DOC,
    },
    ConnectedApi {
        description: "USDⓈ-M futures exchange information, demo",
        api: FUTURES_EXCHANGE_INFO_DEMO.url,
        doc: FUTURES_EXCHANGE_INFO_DOC,
    },
    ConnectedApi {
        description: "Spot klines, live",
        api: SPOT_KLINES_LIVE.url,
        doc: SPOT_KLINES_DOC,
    },
    ConnectedApi {
        description: "Spot klines, demo",
        api: SPOT_KLINES_DEMO.url,
        doc: SPOT_KLINES_DOC,
    },
    ConnectedApi {
        description: "USDⓈ-M futures klines, live",
        api: FUTURES_KLINES_LIVE.url,
        doc: FUTURES_KLINES_DOC,
    },
    ConnectedApi {
        description: "USDⓈ-M futures klines, demo",
        api: FUTURES_KLINES_DEMO.url,
        doc: FUTURES_KLINES_DOC,
    },
];

#[cfg(test)]
mod tests {
    use strum::IntoEnumIterator;

    use super::*;

    #[test]
    fn index_follows_declaration_order() {
        for (position, endpoint) in BinanceEndpoint::iter().enumerate() {
            assert_eq!(position, endpoint.index());
            assert_eq!(Some(endpoint), BinanceEndpoint::from_repr(position));
        }
        assert_eq!(BinanceEndpoint::COUNT, BinanceEndpoint::iter().count());
    }

    #[test]
    fn exchange_info_urls_are_listed_in_connected_apis() {
        for endpoint in [
            SPOT_EXCHANGE_INFO_LIVE,
            SPOT_EXCHANGE_INFO_DEMO,
            FUTURES_EXCHANGE_INFO_LIVE,
            FUTURES_EXCHANGE_INFO_DEMO,
        ] {
            assert!(
                CONNECTED_APIS.iter().any(|api| api.api == endpoint.url),
                "{}",
                endpoint.url
            );
        }
    }

    #[test]
    fn kline_urls_and_limits_follow_the_market() {
        for (demo, underlying_type, url, limit) in [
            (false, UnderlyingType::Spot, SPOT_KLINES_LIVE.url, 1000),
            (true, UnderlyingType::Spot, SPOT_KLINES_DEMO.url, 1000),
            (
                false,
                UnderlyingType::Perpetual,
                FUTURES_KLINES_LIVE.url,
                1500,
            ),
            (
                true,
                UnderlyingType::Perpetual,
                FUTURES_KLINES_DEMO.url,
                1500,
            ),
        ] {
            let endpoint = kline(demo, underlying_type);
            assert_eq!(url, endpoint.url);
            assert_eq!(limit, kline_limit(underlying_type));
        }
        for endpoint in [
            SPOT_KLINES_LIVE,
            SPOT_KLINES_DEMO,
            FUTURES_KLINES_LIVE,
            FUTURES_KLINES_DEMO,
        ] {
            assert!(
                CONNECTED_APIS.iter().any(|api| api.api == endpoint.url),
                "{}",
                endpoint.url
            );
        }
    }

    #[test]
    fn depth_urls_are_listed_in_connected_apis() {
        for endpoint in [SPOT_DEPTH_LIVE, SPOT_DEPTH_DEMO] {
            assert!(
                CONNECTED_APIS.iter().any(|api| api.api == endpoint.url),
                "{}",
                endpoint.url
            );
        }
    }

    #[test]
    fn every_endpoint_url_is_listed_in_connected_apis() {
        for endpoint in BinanceEndpoint::iter() {
            for demo in [false, true] {
                let url = endpoint.url(demo);
                assert!(
                    url.contains("demo") == demo,
                    "{endpoint} demo {demo}: {url}"
                );
                assert!(CONNECTED_APIS.iter().any(|api| api.api == url), "{url}");
            }
        }
    }

    #[test]
    fn every_rest_endpoint_has_one_host_budget() {
        let budgets = host_budgets();
        for endpoint in [
            SPOT_EXCHANGE_INFO_LIVE,
            SPOT_EXCHANGE_INFO_DEMO,
            FUTURES_EXCHANGE_INFO_LIVE,
            FUTURES_EXCHANGE_INFO_DEMO,
            SPOT_DEPTH_LIVE,
            SPOT_DEPTH_DEMO,
            SPOT_KLINES_LIVE,
            SPOT_KLINES_DEMO,
            FUTURES_KLINES_LIVE,
            FUTURES_KLINES_DEMO,
        ] {
            assert!(
                budgets.iter().any(|budget| budget.host == endpoint.host),
                "{} has no budget",
                endpoint.url
            );
        }
        let mut hosts: Vec<String> = budgets
            .iter()
            .map(|budget| budget.host.to_string())
            .collect();
        hosts.sort();
        hosts.dedup();
        assert_eq!(budgets.len(), hosts.len(), "a host has one budget");
    }
}
