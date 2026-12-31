//! The Binance APIs the strategy's private streams call, for `/connected_apis` and documentation.

use layline::types::{ConnectedApi, UnderlyingType};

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
    use super::*;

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
}
