//! Binance WebSocket API request signing and wire encoding.
//!
//! Outbound order requests are encoded directly into a pre-allocated buffer in fixed alphabetical
//! parameter order. Logging runs strictly after the frame has been handed to the socket.

use std::fmt::Write;
use std::num::NonZeroU64;
use std::str::from_utf8;

use anyhow::Result;
use hmac::{Hmac, KeyInit, Mac};
use secrecy::{ExposeSecret, SecretString};
use sha2::Sha256;
use tracing::info;

use crate::order::OrderType;
use crate::protocol::{CancelOrderCommand, PlaceOrderCommand};
use layline::time::NANOSECONDS_PER_MILLISECOND;
use layline::types::{Side, UnderlyingType};

const RECV_WINDOW_MILLISECONDS: u64 = 5_000;
pub(super) const SPOT_SUBSCRIBE_METHOD: &str = "userDataStream.subscribe.signature";
pub(super) const SPOT_SUBSCRIBE_REQUEST_ID: &str = "1";
const QUERY_BUFFER_CAPACITY: usize = 384;
const WIRE_BUFFER_CAPACITY: usize = 512;

type HmacSha256 = Hmac<Sha256>;

pub(super) fn spot_subscribe_request(
    api_key: &SecretString,
    secret_key: &SecretString,
    now_nanoseconds: NonZeroU64,
) -> Result<String> {
    let timestamp_milliseconds = now_nanoseconds.get() / NANOSECONDS_PER_MILLISECOND;
    let api_key_str = api_key.expose_secret();
    let mut query = String::with_capacity(160);
    write!(
        &mut query,
        "apiKey={api_key_str}&recvWindow={RECV_WINDOW_MILLISECONDS}&timestamp={timestamp_milliseconds}"
    )?;
    let signature = sign_hex_stack(secret_key.expose_secret(), &query);
    let signature_str = signature.as_str();
    let mut frame = String::with_capacity(256);
    write!(
        &mut frame,
        r#"{{"id":"{SPOT_SUBSCRIBE_REQUEST_ID}","method":"{SPOT_SUBSCRIBE_METHOD}","params":{{"apiKey":"{api_key_str}","recvWindow":{RECV_WINDOW_MILLISECONDS},"signature":"{signature_str}","timestamp":{timestamp_milliseconds}}}}}"#
    )?;
    Ok(frame)
}

/// Encodes a signed Binance `order.place` WebSocket API frame in fixed alphabetical key order.
pub(super) fn encode_place_request(
    command: &PlaceOrderCommand,
    api_key: &SecretString,
    secret_key: &SecretString,
    now_nanoseconds: NonZeroU64,
) -> Result<(String, u64)> {
    let timestamp_milliseconds = now_nanoseconds.get() / NANOSECONDS_PER_MILLISECOND;
    let api_key_str = api_key.expose_secret();
    let client_order_id = command.client_order_id.as_str();
    let price = command.price;
    let quantity = command.size;
    // Only USDⓈ-M perpetual/futures support `reduceOnly`; Binance's spot WS API rejects it.
    let include_reduce_only = command.reduce_only
        && command.venue_market_key.underlying_type == UnderlyingType::Perpetual;
    let side = side_str(command.side);
    let symbol = command.exchange_symbol.as_str();
    let time_in_force = time_in_force_str(command.post_only);
    let order_type = order_type_str(command.order_type);

    // Parameters MUST appear in exact ASCII key order for Binance's WebSocket API signature:
    // apiKey, newClientOrderId, [price], quantity, recvWindow, [reduceOnly], side, symbol,
    // [timeInForce], timestamp, type.
    // Worst-case length (64-char apiKey + 36-char clientOrderId + 32-char symbol + decimals) is
    // ~305 bytes; 384 avoids reallocations.
    let mut query = String::with_capacity(QUERY_BUFFER_CAPACITY);
    write!(
        &mut query,
        "apiKey={api_key_str}&newClientOrderId={client_order_id}"
    )?;
    if command.order_type == OrderType::Limit {
        write!(&mut query, "&price={price}")?;
    }
    write!(
        &mut query,
        "&quantity={quantity}&recvWindow={RECV_WINDOW_MILLISECONDS}"
    )?;
    if include_reduce_only {
        query.push_str("&reduceOnly=true");
    }
    write!(&mut query, "&side={side}&symbol={symbol}")?;
    if command.order_type == OrderType::Limit {
        write!(&mut query, "&timeInForce={time_in_force}")?;
    }
    write!(
        &mut query,
        "&timestamp={timestamp_milliseconds}&type={order_type}"
    )?;

    let signature = sign_hex_stack(secret_key.expose_secret(), &query);
    let signature_str = signature.as_str();
    let request_id = command.request_id.get();

    let mut frame = String::with_capacity(WIRE_BUFFER_CAPACITY);
    write!(
        &mut frame,
        r#"{{"id":"{request_id}","method":"order.place","params":{{"apiKey":"{api_key_str}","newClientOrderId":"{client_order_id}""#
    )?;
    if command.order_type == OrderType::Limit {
        write!(&mut frame, r#","price":"{price}""#)?;
    }
    write!(
        &mut frame,
        r#","quantity":"{quantity}","recvWindow":"{RECV_WINDOW_MILLISECONDS}""#
    )?;
    if include_reduce_only {
        frame.push_str(r#","reduceOnly":"true""#);
    }
    write!(
        &mut frame,
        r#","side":"{side}","signature":"{signature_str}","symbol":"{symbol}""#
    )?;
    if command.order_type == OrderType::Limit {
        write!(&mut frame, r#","timeInForce":"{time_in_force}""#)?;
    }
    write!(
        &mut frame,
        r#","timestamp":"{timestamp_milliseconds}","type":"{order_type}"}}}}"#
    )?;
    Ok((frame, timestamp_milliseconds))
}

/// Encodes a signed Binance `order.cancel` WebSocket API frame in fixed alphabetical key order.
pub(super) fn encode_cancel_request(
    command: &CancelOrderCommand,
    api_key: &SecretString,
    secret_key: &SecretString,
    now_nanoseconds: NonZeroU64,
) -> Result<(String, u64)> {
    let timestamp_milliseconds = now_nanoseconds.get() / NANOSECONDS_PER_MILLISECOND;
    let api_key_str = api_key.expose_secret();
    let orig_client_order_id = command.client_order_id.as_str();
    let symbol = command.exchange_symbol.as_str();

    // Alphabetical key order: apiKey, origClientOrderId, recvWindow, symbol, timestamp.
    let mut query = String::with_capacity(192);
    write!(
        &mut query,
        "apiKey={api_key_str}&origClientOrderId={orig_client_order_id}&recvWindow={RECV_WINDOW_MILLISECONDS}&symbol={symbol}&timestamp={timestamp_milliseconds}"
    )?;
    let signature = sign_hex_stack(secret_key.expose_secret(), &query);
    let signature_str = signature.as_str();
    let request_id = command.request_id.get();

    let mut frame = String::with_capacity(384);
    write!(
        &mut frame,
        r#"{{"id":"{request_id}","method":"order.cancel","params":{{"apiKey":"{api_key_str}","origClientOrderId":"{orig_client_order_id}","recvWindow":"{RECV_WINDOW_MILLISECONDS}","signature":"{signature_str}","symbol":"{symbol}","timestamp":"{timestamp_milliseconds}"}}}}"#
    )?;
    Ok((frame, timestamp_milliseconds))
}

/// Logs a redacted summary of a place request strictly AFTER the frame has been flushed to the wire.
pub(super) fn log_sent_place(command: &PlaceOrderCommand, timestamp_milliseconds: u64) {
    let underlying_type = command.venue_market_key.underlying_type;
    let request_id = command.request_id;
    let client_order_id = command.client_order_id;
    let symbol = command.exchange_symbol;
    let side = side_str(command.side);
    let order_type = order_type_str(command.order_type);
    let price = command.price;
    let size = command.size;
    info!(
        "sent Binance {underlying_type:?} order.place: id={request_id} client_order_id={client_order_id} symbol={symbol} side={side} type={order_type} price={price} size={size} timestamp={timestamp_milliseconds}"
    );
}

/// Logs a redacted summary of a cancel request strictly AFTER the frame has been flushed to the wire.
pub(super) fn log_sent_cancel(command: &CancelOrderCommand, timestamp_milliseconds: u64) {
    let underlying_type = command.venue_market_key.underlying_type;
    let request_id = command.request_id;
    let client_order_id = command.client_order_id;
    let symbol = command.exchange_symbol;
    info!(
        "sent Binance {underlying_type:?} order.cancel: id={request_id} orig_client_order_id={client_order_id} symbol={symbol} timestamp={timestamp_milliseconds}"
    );
}

fn side_str(side: Side) -> &'static str {
    match side {
        Side::Buy => "BUY",
        Side::Sell => "SELL",
    }
}

fn order_type_str(order_type: OrderType) -> &'static str {
    match order_type {
        OrderType::Limit => "LIMIT",
        OrderType::Market => "MARKET",
    }
}

fn time_in_force_str(post_only: bool) -> &'static str {
    if post_only { "GTX" } else { "GTC" }
}

struct HexSignature([u8; 64]);

impl HexSignature {
    fn as_str(&self) -> &str {
        from_utf8(&self.0).expect("hex encoding produces ASCII bytes")
    }
}

fn sign_hex_stack(secret_key: &str, payload: &str) -> HexSignature {
    let mut hmac = HmacSha256::new_from_slice(secret_key.as_bytes())
        .expect("HMAC-SHA256 accepts a key of any length");
    hmac.update(payload.as_bytes());
    let digest = hmac.finalize().into_bytes();
    let mut output = [0u8; 64];
    hex::encode_to_slice(digest, &mut output).expect("SHA-256 digest hex fits in 64 bytes");
    HexSignature(output)
}

#[cfg(test)]
mod tests {
    use rust_decimal::dec;
    use serde_json::{Value, from_str, json};

    use super::*;
    use crate::order::ClientOrderId;
    use crate::protocol::{ExchangeSymbol, VenueMarketKey};
    use layline::types::Exchange;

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
    fn encodes_and_signs_limit_market_and_cancel_requests() {
        let api_key = SecretString::from(API_KEY.to_owned());
        let secret_key = SecretString::from(SECRET_KEY.to_owned());
        let limit_command = PlaceOrderCommand {
            request_id: NOW_NANOSECONDS,
            client_order_id: ClientOrderId::from_nanoseconds(NOW_NANOSECONDS),
            venue_market_key: VenueMarketKey {
                exchange: Exchange::Binance,
                underlying_type: UnderlyingType::Spot,
            },
            exchange_symbol: ExchangeSymbol::new("BTCUSDT").expect("valid"),
            side: Side::Buy,
            order_type: OrderType::Limit,
            price: dec!(101.5),
            size: dec!(1),
            post_only: false,
            reduce_only: true,
        };
        let (request, timestamp_ms) =
            encode_place_request(&limit_command, &api_key, &secret_key, NOW_NANOSECONDS)
                .expect("limit place encodes");
        log_sent_place(&limit_command, timestamp_ms);
        let value: Value = from_str(&request).expect("valid JSON");
        assert_eq!("order.place", value["method"]);
        assert_eq!("1792800000000000000", value["id"]);
        // Matches the exact HMAC-SHA256 digest of the sorted query string.
        assert_eq!(
            "4499126aeb43fac460af62dd474e343d2bd7cfb8ff218aa215ff4436c7e00d69",
            value["params"]["signature"]
        );
        assert!(value["params"].get("reduceOnly").is_none());

        let perp_market_command = PlaceOrderCommand {
            venue_market_key: VenueMarketKey {
                exchange: Exchange::Binance,
                underlying_type: UnderlyingType::Perpetual,
            },
            side: Side::Sell,
            order_type: OrderType::Market,
            post_only: true,
            reduce_only: true,
            ..limit_command
        };
        let (perp_frame, _) =
            encode_place_request(&perp_market_command, &api_key, &secret_key, NOW_NANOSECONDS)
                .expect("market place encodes");
        let perp_value: Value = from_str(&perp_frame).expect("valid JSON");
        assert_eq!("MARKET", perp_value["params"]["type"]);
        assert_eq!("SELL", perp_value["params"]["side"]);
        assert_eq!("true", perp_value["params"]["reduceOnly"]);
        assert!(perp_value["params"].get("price").is_none());

        let cancel_command = CancelOrderCommand {
            request_id: NOW_NANOSECONDS,
            client_order_id: ClientOrderId::from_nanoseconds(NOW_NANOSECONDS),
            venue_market_key: limit_command.venue_market_key,
            exchange_symbol: limit_command.exchange_symbol,
        };
        let (cancel_frame, cancel_ts) =
            encode_cancel_request(&cancel_command, &api_key, &secret_key, NOW_NANOSECONDS)
                .expect("cancel encodes");
        log_sent_cancel(&cancel_command, cancel_ts);
        let cancel_value: Value = from_str(&cancel_frame).expect("valid JSON");
        assert_eq!("order.cancel", cancel_value["method"]);
        assert_eq!(
            "1792800000000000000",
            cancel_value["params"]["origClientOrderId"]
        );
    }
}
