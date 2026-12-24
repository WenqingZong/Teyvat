//! Binance spot WebSocket API request signing.

use std::collections::BTreeMap;
use std::num::NonZeroU64;

use anyhow::Result;
use hmac::{Hmac, KeyInit, Mac};
use secrecy::{ExposeSecret, SecretString};
use serde_json::json;
use sha2::Sha256;
use tracing::info;

use layline::time::NANOSECONDS_PER_MILLISECOND;

const RECV_WINDOW_MILLISECONDS: u64 = 5_000;
pub(super) const SPOT_SUBSCRIBE_METHOD: &str = "userDataStream.subscribe.signature";
pub(super) const SPOT_SUBSCRIBE_REQUEST_ID: &str = "1";

type HmacSha256 = Hmac<Sha256>;

pub(super) fn spot_subscribe_request(
    api_key: &SecretString,
    secret_key: &SecretString,
    now_nanoseconds: NonZeroU64,
) -> Result<String> {
    let timestamp_milliseconds = now_nanoseconds.get() / NANOSECONDS_PER_MILLISECOND;
    let api_key = api_key.expose_secret();
    let payload = format!(
        "apiKey={api_key}&recvWindow={RECV_WINDOW_MILLISECONDS}&timestamp={timestamp_milliseconds}"
    );
    let signature = sign(secret_key.expose_secret(), &payload);
    let request = json!({
        "id": SPOT_SUBSCRIBE_REQUEST_ID,
        "method": SPOT_SUBSCRIBE_METHOD,
        "params": {
            "apiKey": api_key,
            "signature": signature,
            "timestamp": timestamp_milliseconds,
            "recvWindow": RECV_WINDOW_MILLISECONDS,
        },
    });
    Ok(serde_json::to_string(&request)?)
}

pub(super) fn signed_request(
    method: &str,
    request_id: u64,
    mut params: BTreeMap<&'static str, String>,
    api_key: &SecretString,
    secret_key: &SecretString,
    now_nanoseconds: NonZeroU64,
) -> Result<String> {
    let timestamp_milliseconds = now_nanoseconds.get() / NANOSECONDS_PER_MILLISECOND;
    let api_key = api_key.expose_secret();
    params.insert("apiKey", api_key.to_owned());
    params.insert("recvWindow", RECV_WINDOW_MILLISECONDS.to_string());
    params.insert("timestamp", timestamp_milliseconds.to_string());
    let payload = params
        .iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect::<Vec<_>>()
        .join("&");
    let signature = sign(secret_key.expose_secret(), &payload);
    params.insert("signature", signature);
    let mut log_params = params.clone();
    log_params.insert("apiKey", "[REDACTED]".to_owned());
    log_params.insert("signature", "[REDACTED]".to_owned());
    let log_request = json!({
        "id": request_id.to_string(),
        "method": method,
        "params": log_params,
    });
    info!(
        "sending Binance request:\n{}",
        serde_json::to_string_pretty(&log_request)?
    );
    let request = json!({
        "id": request_id.to_string(),
        "method": method,
        "params": params,
    });
    Ok(serde_json::to_string(&request)?)
}

fn sign(secret_key: &str, payload: &str) -> String {
    let mut hmac = HmacSha256::new_from_slice(secret_key.as_bytes())
        .expect("HMAC-SHA256 accepts a key of any length");
    hmac.update(payload.as_bytes());
    hex::encode(hmac.finalize().into_bytes())
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, from_str, json};

    use super::*;

    const API_KEY: &str = "test-api-key";
    const SECRET_KEY: &str = "test-secret-key";
    /// 2026-10-24 00:00:00 UTC.
    const NOW_NANOSECONDS: NonZeroU64 =
        NonZeroU64::new(1_792_800_000_000_000_000).expect("not zero");

    #[test]
    fn signs_spot_user_data_subscribe_request() {
        let request = spot_subscribe_request(
            &SecretString::from(API_KEY.to_owned()),
            &SecretString::from(SECRET_KEY.to_owned()),
            NOW_NANOSECONDS,
        )
        .expect("the request serializes");
        let value: Value = from_str(&request).expect("the request is JSON");
        assert_eq!(
            json!({
                "id": "1",
                "method": "userDataStream.subscribe.signature",
                "params": {
                    "apiKey": API_KEY,
                    "recvWindow": 5_000,
                    "signature": "0ab3b04b00dec1b2bf8161cca1e7488b3805b4f4031cdc3a5ba57659cd76957d",
                    "timestamp": 1_792_800_000_000u64,
                },
            }),
            value
        );
    }

    #[test]
    fn signs_an_order_place_request_with_sorted_parameters() {
        let mut params = BTreeMap::new();
        params.insert("symbol", "BTCUSDT".to_owned());
        params.insert("side", "BUY".to_owned());
        params.insert("type", "LIMIT".to_owned());
        params.insert("timeInForce", "GTC".to_owned());
        params.insert("price", "101.5".to_owned());
        params.insert("quantity", "1".to_owned());
        params.insert("newClientOrderId", "1792800000000000000".to_owned());
        let request = signed_request(
            "order.place",
            1_792_800_000_000_000_000,
            params,
            &SecretString::from(API_KEY.to_owned()),
            &SecretString::from(SECRET_KEY.to_owned()),
            NOW_NANOSECONDS,
        )
        .expect("the request serializes");
        let value: Value = from_str(&request).expect("the request is JSON");
        assert_eq!("order.place", value["method"]);
        assert_eq!("1792800000000000000", value["id"]);
        assert_eq!(
            "4499126aeb43fac460af62dd474e343d2bd7cfb8ff218aa215ff4436c7e00d69",
            value["params"]["signature"]
        );
        assert_eq!("1792800000000", value["params"]["timestamp"]);
        assert_eq!("BTCUSDT", value["params"]["symbol"]);
    }
}
