//! Binance spot WebSocket API request signing.

use std::num::NonZeroU64;

use anyhow::Result;
use hmac::{Hmac, KeyInit, Mac};
use secrecy::{ExposeSecret, SecretString};
use serde_json::json;
use sha2::Sha256;

const RECV_WINDOW_MILLISECONDS: u64 = 5_000;
// AI TODO: 这个NANO PER MILLI, 应该在layline, time.rs中定义, 然后在这里import. 不要把同一个概念到处定义.
const NANOSECONDS_PER_MILLISECOND: u64 = 1_000_000;
const SPOT_SUBSCRIBE_METHOD: &str = "userDataStream.subscribe.signature";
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
}
