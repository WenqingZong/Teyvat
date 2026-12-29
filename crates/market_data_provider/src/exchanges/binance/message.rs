//! Binance JSON text frames on combined `/stream` paths: replies to our requests, and stream events.
//! Events and acknowledgements take a hand-written path for Binance's compact layout (serde_json costs
//! ~400 ns a frame); anything it does not recognise is logged as an error, so the parser can learn it,
//! and falls back to serde_json, so odd input is never misread.

use std::borrow::Cow;
use std::fmt::{Display, Formatter, Result as FormatResult};
use std::num::NonZeroU64;

use anyhow::{Context, Result, anyhow};
use serde::de::{Deserializer, SeqAccess, Visitor};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tracing::{error, warn};

use super::kline::WsKlineMessage;
use super::venue_stream::FUTURES_DEPTH_CHANNEL;
use layline::time::milliseconds_to_nanoseconds;
use layline::types::{
    Bbo, FixedDecimal, LatencyMetric, MarketData, MarketDataType, ORDER_BOOK_DEPTH, OrderBook,
    Price, PriceLevel, Side, Topic, Trade,
};

/// Futures `@trade` also reports insurance fund and ADL fills, which are not market prints.
const MARKET_ORDER_TYPE: &str = "MARKET";
const COMPACT_STREAM_PREFIX: &str = "{\"stream\":\"";
const COMPACT_DATA_PREFIX: &str = ",\"data\":{";
const COMPACT_SUFFIX: &str = "}}";
const COMPACT_ACKNOWLEDGEMENT_PREFIX: &str = "{\"result\":null,\"id\":";
const COMPACT_ACKNOWLEDGEMENT_SUFFIX: &str = "}";
const SERVER_SHUTDOWN_PREFIX: &str = "{\"e\":\"serverShutdown\"";

#[derive(Serialize)]
pub(super) struct Request<'a> {
    pub(super) method: &'a str,
    pub(super) params: &'a [String],
    pub(super) id: u64,
}

/// What one text frame is, before any handling. `classify_text_frame` is the single entry point.
pub(super) enum TextFrame<'a> {
    Response(Response),
    Event {
        stream: Cow<'a, str>,
        data: EventData<'a>,
    },
    Depth {
        stream: Cow<'a, str>,
        data: DepthEventData,
    },
    Kline {
        stream: Cow<'a, str>,
        data: KlineEventData,
    },
    /// The venue is going down; reconnect at once.
    ServerShutdown,
}

/// A futures partial-depth event: the top ten levels of each side at one moment.
#[derive(Deserialize)]
pub(super) struct DepthEventData {
    #[serde(rename = "T")]
    transaction_time_milliseconds: NonZeroU64,
    #[serde(rename = "u")]
    last_update_id: u64,
    #[serde(rename = "b")]
    bids: TopLevels,
    #[serde(rename = "a")]
    asks: TopLevels,
}

/// Deserializes up to `ORDER_BOOK_DEPTH` `[price, quantity]` pairs directly onto the stack and
/// drains any trailing levels without heap allocation.
struct TopLevels {
    levels: [PriceLevel; ORDER_BOOK_DEPTH as usize],
    count: u8,
}

impl<'de> Deserialize<'de> for TopLevels {
    fn deserialize<DeserializerType: Deserializer<'de>>(
        deserializer: DeserializerType,
    ) -> Result<Self, DeserializerType::Error> {
        struct TopLevelsVisitor;

        impl<'de> Visitor<'de> for TopLevelsVisitor {
            type Value = TopLevels;

            fn expecting(&self, formatter: &mut Formatter<'_>) -> FormatResult {
                formatter.write_str("an array of [price, quantity] levels")
            }

            fn visit_seq<Sequence: SeqAccess<'de>>(
                self,
                mut sequence: Sequence,
            ) -> Result<Self::Value, Sequence::Error> {
                let mut levels = [PriceLevel::EMPTY; ORDER_BOOK_DEPTH as usize];
                let mut count: usize = 0;
                while let Some(pair) = sequence.next_element::<(FixedDecimal, FixedDecimal)>()? {
                    if count < levels.len() {
                        levels[count] = PriceLevel::from(pair);
                        count += 1;
                    }
                }
                Ok(TopLevels {
                    levels,
                    count: count as u8,
                })
            }
        }

        deserializer.deserialize_seq(TopLevelsVisitor)
    }
}

/// A k line event's payload. Only completed bars are published; the bar still forming is ignored.
#[derive(Deserialize)]
pub(super) struct KlineEventData {
    /// The venue's event time, which becomes the bar's `exchange_time_nanoseconds`.
    #[serde(rename = "E")]
    event_time_milliseconds: NonZeroU64,
    #[serde(rename = "k")]
    kline: WsKlineMessage,
}

#[derive(Deserialize)]
struct KlineEnvelope {
    data: KlineEventData,
}

#[derive(Debug)]
pub(super) struct Response {
    /// Missing when the venue could not parse the request at all.
    pub(super) id: Option<u64>,
    pub(super) error: Option<VenueError>,
}

#[derive(Debug, Deserialize)]
pub(super) struct VenueError {
    code: i64,
    msg: String,
}

impl Display for VenueError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FormatResult {
        write!(formatter, "code {}: {}", self.code, self.msg)
    }
}

#[derive(Deserialize)]
struct DepthEnvelope {
    data: DepthEventData,
}

#[derive(Deserialize)]
struct Envelope<'a> {
    #[serde(borrow)]
    stream: Option<Cow<'a, str>>,
    #[serde(borrow)]
    data: Option<EventData<'a>>,
    id: Option<u64>,
    error: Option<VenueError>,
}

/// Every field any parsed event uses, so one pass reads the frame whatever its stream.
///
/// Binance reuses a key with different meanings across event types: `a` is an ask price in
/// `bookTicker` but an aggregate id in `aggTrade`, and `T` is a transaction time in `trade` but the
/// next funding time in `markPrice`. Each `event_to_market_data` branch reads only the fields its own event defines,
/// never another event's; a value that does not fit its declared type rejects the frame, and
/// `classify_text_frame` then falls back to serde_json instead of guessing.
#[derive(Default, Deserialize)]
pub(super) struct EventData<'a> {
    /// Book update id of a `bookTicker`. Each field is optional because one frame carries only its
    /// own event type's fields, and `event_to_market_data` requires the ones its topic needs.
    #[serde(rename = "u")]
    update_id: Option<u64>,
    #[serde(rename = "b")]
    bid_price: Option<FixedDecimal>,
    #[serde(rename = "B")]
    bid_size: Option<FixedDecimal>,
    /// Also `aggTrade`'s aggregate id, which parses as a number here and is never read.
    #[serde(rename = "a")]
    ask_price: Option<FixedDecimal>,
    #[serde(rename = "A")]
    ask_size: Option<FixedDecimal>,
    /// Event time in milliseconds, the market time of a mark-price event.
    #[serde(rename = "E")]
    event_time_milliseconds: Option<u64>,
    /// Transaction time in milliseconds; spot `bookTicker` has none, and a mark-price event's `T` is
    /// the next funding time, not a market time.
    #[serde(rename = "T")]
    transaction_time_milliseconds: Option<u64>,
    #[serde(rename = "t")]
    trade_id: Option<u64>,
    /// Id of an `aggTrade`'s last fill.
    #[serde(rename = "l")]
    last_trade_id: Option<u64>,
    #[serde(rename = "p")]
    price: Option<FixedDecimal>,
    /// Index price of a `markPrice` event; `p` is its mark price.
    #[serde(rename = "i")]
    index_price: Option<FixedDecimal>,
    #[serde(rename = "q")]
    size: Option<FixedDecimal>,
    #[serde(rename = "m")]
    buyer_is_maker: Option<bool>,
    #[serde(rename = "X", borrow)]
    order_type: Option<Cow<'a, str>>,
}

impl<'a> EventData<'a> {
    /// `None` if a known field holds something unexpected.
    fn set(&mut self, key: &str, value: &'a str) -> Option<()> {
        match key {
            "u" => self.update_id = Some(value.parse().ok()?),
            "b" => self.bid_price = Some(value.parse().ok()?),
            "B" => self.bid_size = Some(value.parse().ok()?),
            "a" => self.ask_price = Some(value.parse().ok()?),
            "A" => self.ask_size = Some(value.parse().ok()?),
            "E" => self.event_time_milliseconds = Some(value.parse().ok()?),
            "T" => self.transaction_time_milliseconds = Some(value.parse().ok()?),
            "t" => self.trade_id = Some(value.parse().ok()?),
            "l" => self.last_trade_id = Some(value.parse().ok()?),
            "p" => self.price = Some(value.parse().ok()?),
            "i" => self.index_price = Some(value.parse().ok()?),
            "q" => self.size = Some(value.parse().ok()?),
            "m" => self.buyer_is_maker = Some(value.parse().ok()?),
            "X" => self.order_type = Some(Cow::Borrowed(value)),
            _ => {}
        }
        Some(())
    }
}

pub(super) fn classify_text_frame(text: &str) -> Result<TextFrame<'_>> {
    if text.starts_with(SERVER_SHUTDOWN_PREFIX) {
        return Ok(TextFrame::ServerShutdown);
    }
    if let Some(stream) = compact_stream(text) {
        if is_partial_depth_stream(stream) {
            let data = match parse_compact_depth(text) {
                Some(parsed) => parsed,
                None => depth_event_data(text)?,
            };
            return Ok(TextFrame::Depth {
                stream: Cow::Borrowed(stream),
                data,
            });
        }
        if is_kline_stream(stream) {
            return Ok(TextFrame::Kline {
                stream: Cow::Borrowed(stream),
                data: kline_event_data(text)?,
            });
        }
        if let Some((_, data)) = parse_compact_event(text) {
            return Ok(TextFrame::Event {
                stream: Cow::Borrowed(stream),
                data,
            });
        }
    }
    if let Some(id) = parse_compact_acknowledgement(text) {
        return Ok(TextFrame::Response(Response {
            id: Some(id),
            error: None,
        }));
    }
    warn!("the hand-written JSON parser does not recognise {text}; falling back to serde_json");
    match parse_with_serde(text) {
        Ok(frame) => Ok(frame),
        Err(error) => {
            error!("serde_json cannot parse the frame either: {error:#}: {text}");
            panic!("serde_json cannot parse the frame either: {error:#}");
        }
    }
}

fn compact_stream(text: &str) -> Option<&str> {
    text.strip_prefix(COMPACT_STREAM_PREFIX)?
        .split_once('"')
        .map(|(stream, _)| stream)
}

/// Only the partial-depth stream carries whole levels; a diff stream's `b`/`a` are changes to them,
/// so reading one as a snapshot would publish a book that is missing every untouched level.
fn is_partial_depth_stream(stream: &str) -> bool {
    stream
        .split_once('@')
        .is_some_and(|(_, channel)| channel == FUTURES_DEPTH_CHANNEL)
}

/// A kline event carries its bar in a nested `k` object, so the flat hand-written parser declines it
/// and this serde path reads it.
fn is_kline_stream(stream: &str) -> bool {
    stream
        .split_once('@')
        .is_some_and(|(_, channel)| channel == super::venue_stream::KLINE_CHANNEL)
}

fn kline_event_data(text: &str) -> Result<KlineEventData> {
    let KlineEnvelope { data } = serde_json::from_str(text)?;
    Ok(data)
}

/// A depth event's `data`, wherever the frame came from.
fn depth_event_data(text: &str) -> Result<DepthEventData> {
    let DepthEnvelope { data } = serde_json::from_str(text)?;
    Ok(data)
}

/// Reads `{"result":null,"id":N}`, Binance's answer to a request that succeeded.
fn parse_compact_acknowledgement(text: &str) -> Option<u64> {
    text.strip_prefix(COMPACT_ACKNOWLEDGEMENT_PREFIX)?
        .strip_suffix(COMPACT_ACKNOWLEDGEMENT_SUFFIX)?
        .parse()
        .ok()
}

/// Fast zero-allocation single-pass parser for compact `@depth10@100ms` JSON frames; returns `None`
/// on any unexpected layout or missing required field so `classify_text_frame` falls back to serde.
fn parse_compact_depth(text: &str) -> Option<DepthEventData> {
    let mut cursor = Cursor { text, position: 0 };
    cursor.expect(COMPACT_STREAM_PREFIX)?;
    let stream = cursor.string()?;
    if !is_partial_depth_stream(stream) {
        return None;
    }
    cursor.expect(COMPACT_DATA_PREFIX)?;
    let mut transaction_time_option: Option<NonZeroU64> = None;
    let mut last_update_id_option: Option<u64> = None;
    let mut bids_option: Option<TopLevels> = None;
    let mut asks_option: Option<TopLevels> = None;
    loop {
        cursor.expect("\"")?;
        let key = cursor.string()?;
        cursor.expect(":")?;
        match key {
            "T" => {
                let milliseconds: u64 = cursor.scalar()?.parse().ok()?;
                transaction_time_option = Some(NonZeroU64::new(milliseconds)?);
            }
            "u" => {
                last_update_id_option = Some(cursor.scalar()?.parse().ok()?);
            }
            "b" => {
                bids_option = Some(cursor.top_levels()?);
            }
            "a" => {
                asks_option = Some(cursor.top_levels()?);
            }
            _ => match cursor.peek()? {
                b'"' => {
                    cursor.position += 1;
                    cursor.string()?;
                }
                b'{' | b'[' => return None,
                _ => {
                    cursor.scalar()?;
                }
            },
        }
        match cursor.peek()? {
            b',' => cursor.position += 1,
            _ => {
                if cursor.rest() != COMPACT_SUFFIX {
                    return None;
                }
                return Some(DepthEventData {
                    transaction_time_milliseconds: transaction_time_option?,
                    last_update_id: last_update_id_option?,
                    bids: bids_option?,
                    asks: asks_option?,
                });
            }
        }
    }
}

/// Reads `{"stream":"…","data":{…}}` with a flat `data` object and no whitespace, escapes or nesting,
/// which is how Binance sends every event. One pass over the bytes, no substring search; `None` hands
/// anything else to serde_json.
fn parse_compact_event(text: &str) -> Option<(&str, EventData<'_>)> {
    let mut cursor = Cursor { text, position: 0 };
    cursor.expect(COMPACT_STREAM_PREFIX)?;
    let stream = cursor.string()?;
    cursor.expect(COMPACT_DATA_PREFIX)?;
    let mut data = EventData::default();
    loop {
        cursor.expect("\"")?;
        let key = cursor.string()?;
        cursor.expect(":")?;
        let value = match cursor.peek()? {
            b'"' => {
                cursor.position += 1;
                cursor.string()?
            }
            b'{' | b'[' => return None,
            _ => cursor.scalar()?,
        };
        data.set(key, value)?;
        match cursor.peek()? {
            b',' => cursor.position += 1,
            _ => return (cursor.rest() == COMPACT_SUFFIX).then_some((stream, data)),
        }
    }
}

struct Cursor<'a> {
    text: &'a str,
    position: usize,
}

impl<'a> Cursor<'a> {
    fn peek(&self) -> Option<u8> {
        self.text.as_bytes().get(self.position).copied()
    }

    fn rest(&self) -> &'a str {
        self.text.get(self.position..).unwrap_or_default()
    }

    fn expect(&mut self, literal: &str) -> Option<()> {
        self.rest()
            .starts_with(literal)
            .then(|| self.position += literal.len())
    }

    /// The rest of a string whose opening quote is consumed, up to its closing quote; `None` on an escape.
    fn string(&mut self) -> Option<&'a str> {
        let start = self.position;
        loop {
            match self.peek()? {
                b'"' => break,
                b'\\' => return None,
                _ => self.position += 1,
            }
        }
        let value = self.text.get(start..self.position)?;
        self.position += 1;
        Some(value)
    }

    /// A number, boolean or null, up to the `,` or `}` after it.
    fn scalar(&mut self) -> Option<&'a str> {
        let start = self.position;
        while !matches!(self.peek()?, b',' | b'}') {
            self.position += 1;
        }
        self.text.get(start..self.position)
    }

    /// Reads `[["price","qty"],…]` up to `ORDER_BOOK_DEPTH` levels onto the stack.
    fn top_levels(&mut self) -> Option<TopLevels> {
        self.expect("[")?;
        let mut levels = [PriceLevel::EMPTY; ORDER_BOOK_DEPTH as usize];
        let mut count: usize = 0;
        if self.peek()? == b']' {
            self.position += 1;
            return Some(TopLevels { levels, count: 0 });
        }
        loop {
            self.expect("[\"")?;
            let price = FixedDecimal::from_str_exact(self.string()?).ok()?;
            self.expect(",\"")?;
            let size = FixedDecimal::from_str_exact(self.string()?).ok()?;
            self.expect("]")?;
            if count < levels.len() {
                levels[count] = PriceLevel { price, size };
                count += 1;
            }
            match self.peek()? {
                b',' => self.position += 1,
                b']' => {
                    self.position += 1;
                    return Some(TopLevels {
                        levels,
                        count: count as u8,
                    });
                }
                _ => return None,
            }
        }
    }
}

fn parse_with_serde(text: &str) -> Result<TextFrame<'_>> {
    let value: Value = serde_json::from_str(text)?;
    if let Some(stream) = value.get("stream").and_then(Value::as_str)
        && is_partial_depth_stream(stream)
    {
        return Ok(TextFrame::Depth {
            stream: Cow::Owned(stream.to_owned()),
            data: depth_event_data(text)?,
        });
    }
    if let Some(stream) = value.get("stream").and_then(Value::as_str)
        && is_kline_stream(stream)
    {
        return Ok(TextFrame::Kline {
            stream: Cow::Owned(stream.to_owned()),
            data: kline_event_data(text)?,
        });
    }
    let envelope: Envelope = serde_json::from_str(text)?;
    match (envelope.stream, envelope.data) {
        (Some(stream), Some(data)) => Ok(TextFrame::Event { stream, data }),
        _ if envelope.id.is_some() || envelope.error.is_some() => {
            Ok(TextFrame::Response(Response {
                id: envelope.id,
                error: envelope.error,
            }))
        }
        _ => Err(anyhow!("neither an event nor a response")),
    }
}

/// `None` for a futures fill that is not a market trade.
pub(super) fn event_to_market_data(
    topic: Topic,
    data: &EventData,
    latency_metric: LatencyMetric,
) -> Result<Option<MarketData>> {
    let market_data = match topic.market_data_type {
        MarketDataType::Bbo => MarketData::Bbo(Bbo {
            instrument: topic.instrument,
            exchange_time_nanoseconds: data
                .transaction_time_milliseconds
                .map(milliseconds_to_nanoseconds),
            latency_metric,
            ask_price: required(data.ask_price, "a")?,
            ask_size: required(data.ask_size, "A")?,
            bid_price: required(data.bid_price, "b")?,
            bid_size: required(data.bid_size, "B")?,
            sequence: required(data.update_id, "u")?,
        }),
        MarketDataType::Trade => {
            if data.order_type.as_deref() != Some(MARKET_ORDER_TYPE) {
                return Ok(None);
            }
            MarketData::Trade(Trade {
                instrument: topic.instrument,
                exchange_time_nanoseconds: data
                    .transaction_time_milliseconds
                    .map(milliseconds_to_nanoseconds),
                latency_metric,
                price: required(data.price, "p")?,
                size: required(data.size, "q")?,
                taker_side: taker_side(required(data.buyer_is_maker, "m")?),
                sequence: required(data.trade_id, "t")?,
            })
        }
        // Binance aggregates only market trades, so no order type is checked.
        MarketDataType::AggregateTrade => MarketData::AggregateTrade(Trade {
            instrument: topic.instrument,
            exchange_time_nanoseconds: data
                .transaction_time_milliseconds
                .map(milliseconds_to_nanoseconds),
            latency_metric,
            price: required(data.price, "p")?,
            size: required(data.size, "q")?,
            taker_side: taker_side(required(data.buyer_is_maker, "m")?),
            sequence: required(data.last_trade_id, "l")?,
        }),
        MarketDataType::OrderBook => {
            return Err(anyhow!("an order book arrives on its own depth event"));
        }
        // `E`, not `T`: a mark-price event's `T` is the next funding time.
        MarketDataType::MarkPrice => MarketData::MarkPrice(Price {
            instrument: topic.instrument,
            exchange_time_nanoseconds: milliseconds_to_nanoseconds(required(
                data.event_time_milliseconds,
                "E",
            )?),
            latency_metric,
            price: required(data.price, "p")?,
        }),
        MarketDataType::IndexPrice => MarketData::IndexPrice(Price {
            instrument: topic.instrument,
            exchange_time_nanoseconds: milliseconds_to_nanoseconds(required(
                data.event_time_milliseconds,
                "E",
            )?),
            latency_metric,
            price: required(data.index_price, "i")?,
        }),
        MarketDataType::Kline => {
            // A k line frame carries a nested `k` object and is classified as `TextFrame::Kline`
            // before this flat-event path. Reaching here means the classifier sent the frame to the
            // wrong parser, so fail loudly instead of publishing a malformed bar.
            return Err(anyhow!("a k line arrives on its own k line event"));
        }
    };
    Ok(Some(market_data))
}

/// One completed k line; `None` while the bar is still forming. Only the venue's completion flag
/// decides that, never this machine's clock.
pub(super) fn kline_event_to_market_data(
    topic: Topic,
    data: &KlineEventData,
    latency_metric: LatencyMetric,
) -> Option<MarketData> {
    if !data.kline.is_closed {
        return None;
    }
    data.kline
        .payload
        .into_kline(
            topic.instrument,
            Some(milliseconds_to_nanoseconds(
                data.event_time_milliseconds.get(),
            )),
            latency_metric,
        )
        .map(MarketData::Kline)
}

/// A futures partial-depth event as one order book; only the top `ORDER_BOOK_DEPTH` levels are kept.
pub(super) fn depth_event_to_order_book(
    topic: Topic,
    data: &DepthEventData,
    latency_metric: LatencyMetric,
) -> OrderBook {
    let exchange_time_nanoseconds = Some(milliseconds_to_nanoseconds(
        data.transaction_time_milliseconds.get(),
    ));
    OrderBook {
        instrument: topic.instrument,
        exchange_time_nanoseconds,
        latency_metric,
        bid_levels: data.bids.levels,
        ask_levels: data.asks.levels,
        bid_count: data.bids.count,
        ask_count: data.asks.count,
        sequence: data.last_update_id,
    }
}

fn required<Value>(value_option: Option<Value>, field: &str) -> Result<Value> {
    value_option.with_context(|| format!("missing field {field}"))
}

/// The buyer resting on the book means the seller took liquidity.
pub(super) fn taker_side(buyer_is_maker: bool) -> Side {
    if buyer_is_maker {
        Side::Sell
    } else {
        Side::Buy
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use layline::types::{Currency, Exchange, Instrument, UnderlyingType};

    fn fixed(text: &str) -> FixedDecimal {
        text.parse().expect("valid test fixed decimal")
    }

    const RECEIVED_TIME_NANOSECONDS: NonZeroU64 =
        NonZeroU64::new(1_792_881_786_600_000_000).expect("not zero");

    fn latency_metric() -> LatencyMetric {
        LatencyMetric::new(RECEIVED_TIME_NANOSECONDS)
    }
    /// Captured on the demo endpoints.
    const SPOT_BOOK_TICKER: &str = r#"{"stream":"btcusdt@bookTicker","data":{"u":6230799530,"s":"BTCUSDT","b":"80586.30000000","B":"3.17369000","a":"80586.31000000","A":"10.52077000"}}"#;
    const FUTURES_BOOK_TICKER: &str = r#"{"stream":"btcusdt@bookTicker","data":{"e":"bookTicker","u":462733955406,"s":"BTCUSDT","ps":"BTCUSDT","b":"80570.70","B":"2.6914","a":"80570.80","A":"187.5753","T":1792881786559,"E":1792881786571,"st":1}}"#;
    const FUTURES_TRADE: &str = r#"{"stream":"btcusdt@trade","data":{"e":"trade","E":1792881786571,"T":1792881786559,"s":"BTCUSDT","t":550507694,"p":"80570.70","q":"0.0015","X":"MARKET","m":true,"st":1}}"#;
    /// Captured from `wss://fstream.binance.com/public/stream` on 2026-11-27.
    const LIVE_FUTURES_DEPTH: &str = r#"{"stream":"btcusdt@depth10@100ms","data":{"e":"depthUpdate","E":1795723910613,"T":1795723910611,"s":"BTCUSDT","ps":"BTCUSDT","U":12250879510569,"u":12250879517064,"pu":12250879510448,"b":[["60726.20","10.649"],["60726.10","0.198"],["60726.00","0.009"],["60725.70","0.001"],["60725.60","0.051"],["60725.50","0.002"],["60725.40","0.002"],["60725.00","0.001"],["60724.90","0.001"],["60724.80","0.003"]],"a":[["60726.30","2.686"],["60726.40","0.027"],["60726.50","0.001"],["60726.90","0.003"],["60727.00","0.001"],["60727.10","0.001"],["60727.30","0.003"],["60727.50","0.003"],["60727.60","0.007"],["60727.70","0.004"]],"st":1}}"#;
    /// Captured on the live `/market` endpoint.
    const FUTURES_AGGREGATE_TRADE: &str = r#"{"stream":"btcusdt@aggTrade","data":{"e":"aggTrade","E":1794415042275,"a":3516577516,"s":"BTCUSDT","p":"74306.60","q":"0.033","nq":"0.033","f":8256744487,"l":8256744489,"T":1794415042160,"m":true,"st":1}}"#;
    /// The mark-price stream shape from Binance's docs; `T` is the next funding time.
    const FUTURES_MARK_PRICE: &str = r#"{"stream":"btcusdt@markPrice@1s","data":{"e":"markPriceUpdate","E":1795723910613,"s":"BTCUSDT","p":"9131.72","i":"9131.60","P":"9131.72","r":"0.00010000","T":1795724700000}}"#;
    /// A completed bar; `t` and `T` are the venue's millisecond open and close times.
    const SPOT_KLINE: &str = r#"{"stream":"btcusdt@kline_5m","data":{"e":"kline","E":1796203500123,"s":"BTCUSDT","k":{"t":1796203200000,"T":1796203499999,"s":"BTCUSDT","i":"5m","f":100,"L":200,"o":"59992.94","c":"59972.30","h":"60002.04","l":"59921.66","v":"19.1033","n":123,"x":true,"q":"1145492.5622174","V":"10.67047","Q":"639733.3600378","B":"0"}}}"#;

    fn topic(underlying_type: UnderlyingType, market_data_type: MarketDataType) -> Topic {
        Topic {
            instrument: Instrument {
                exchange: Exchange::Binance,
                base: Currency::Btc,
                quote: Currency::Usdt,
                underlying_type,
            },
            market_data_type,
        }
    }

    fn parse_kline(text: &str, topic: Topic) -> Option<MarketData> {
        let TextFrame::Kline { stream, data } =
            classify_text_frame(text).expect("the frame is expected to parse")
        else {
            panic!("a kline event is expected");
        };
        assert_eq!("btcusdt", stream.split('@').next().expect("named stream"));
        kline_event_to_market_data(topic, &data, latency_metric())
    }

    fn parse_event(text: &str, topic: Topic) -> Result<Option<MarketData>> {
        let TextFrame::Event { stream, data } =
            classify_text_frame(text).expect("the frame is expected to parse")
        else {
            panic!("an event is expected");
        };
        assert_eq!("btcusdt", stream.split('@').next().expect("named stream"));
        event_to_market_data(topic, &data, latency_metric())
    }

    #[test]
    fn spot_book_ticker_has_no_exchange_time() {
        let topic = topic(UnderlyingType::Spot, MarketDataType::Bbo);
        let Some(MarketData::Bbo(bbo)) =
            parse_event(SPOT_BOOK_TICKER, topic).expect("a valid event")
        else {
            panic!("a BBO is expected");
        };
        assert_eq!(topic.instrument, bbo.instrument);
        assert_eq!(None, bbo.exchange_time_nanoseconds);
        assert_eq!(
            RECEIVED_TIME_NANOSECONDS,
            bbo.latency_metric.kernel_receive_time_nanoseconds
        );
        assert_eq!(fixed("80586.30000000"), bbo.bid_price);
        assert_eq!(fixed("3.17369"), bbo.bid_size);
        assert_eq!(fixed("80586.31"), bbo.ask_price);
        assert_eq!(fixed("10.52077"), bbo.ask_size);
        assert_eq!(6_230_799_530, bbo.sequence);
    }

    #[test]
    fn futures_book_ticker_carries_its_transaction_time() {
        let topic = topic(UnderlyingType::Perpetual, MarketDataType::Bbo);
        let Some(MarketData::Bbo(bbo)) =
            parse_event(FUTURES_BOOK_TICKER, topic).expect("a valid event")
        else {
            panic!("a BBO is expected");
        };
        assert_eq!(
            NonZeroU64::new(1_792_881_786_559_000_000),
            bbo.exchange_time_nanoseconds
        );
        assert_eq!(fixed("80570.70"), bbo.bid_price);
        assert_eq!(fixed("187.5753"), bbo.ask_size);
        assert_eq!(462_733_955_406, bbo.sequence);
    }

    #[test]
    fn futures_market_trade_is_parsed_and_other_fills_skipped() {
        let topic = topic(UnderlyingType::Perpetual, MarketDataType::Trade);
        let Some(MarketData::Trade(trade)) =
            parse_event(FUTURES_TRADE, topic).expect("a valid event")
        else {
            panic!("a trade is expected");
        };
        assert_eq!(
            NonZeroU64::new(1_792_881_786_559_000_000),
            trade.exchange_time_nanoseconds
        );
        assert_eq!(fixed("80570.70"), trade.price);
        assert_eq!(fixed("0.0015"), trade.size);
        assert_eq!(Side::Sell, trade.taker_side);
        assert_eq!(550_507_694, trade.sequence);

        let liquidation = FUTURES_TRADE.replace("MARKET", "INSURANCE_FUND");
        assert!(
            parse_event(&liquidation, topic)
                .expect("a valid event")
                .is_none()
        );
    }

    #[test]
    fn futures_aggregate_trade_is_relayed_as_sent() {
        let topic = topic(UnderlyingType::Perpetual, MarketDataType::AggregateTrade);
        let Some(MarketData::AggregateTrade(trade)) =
            parse_event(FUTURES_AGGREGATE_TRADE, topic).expect("a valid event")
        else {
            panic!("an aggregate trade is expected");
        };
        assert_eq!(topic.instrument, trade.instrument);
        assert_eq!(
            NonZeroU64::new(1_794_415_042_160_000_000),
            trade.exchange_time_nanoseconds
        );
        assert_eq!(fixed("74306.60"), trade.price);
        assert_eq!(fixed("0.033"), trade.size);
        assert_eq!(Side::Sell, trade.taker_side);
        assert_eq!(8_256_744_489, trade.sequence);
    }

    #[test]
    fn a_completed_kline_carries_its_ohlcv_and_the_event_time() {
        let topic = topic(UnderlyingType::Spot, MarketDataType::Kline);
        let Some(MarketData::Kline(kline)) = parse_kline(SPOT_KLINE, topic) else {
            panic!("a kline is expected");
        };
        assert_eq!(topic.instrument, kline.instrument);
        assert_eq!(
            NonZeroU64::new(1_796_203_200_000_000_000).expect("not zero"),
            kline.open_time_nanoseconds
        );
        assert_eq!(
            NonZeroU64::new(1_796_203_500_000_000_000).expect("not zero"),
            kline.close_time_nanoseconds
        );
        assert_eq!(
            NonZeroU64::new(1_796_203_500_123_000_000).expect("not zero"),
            kline
                .exchange_time_nanoseconds
                .expect("the event has a time")
        );
        assert_eq!(fixed("59992.94"), kline.open_price);
        assert_eq!(fixed("60002.04"), kline.high_price);
        assert_eq!(fixed("59921.66"), kline.low_price);
        assert_eq!(fixed("59972.30"), kline.close_price);
        assert_eq!(fixed("19.1033"), kline.base_volume);
        assert_eq!(fixed("1145492.5622174"), kline.quote_volume);
    }

    #[test]
    fn the_forming_kline_is_not_published() {
        let forming = SPOT_KLINE.replace("\"x\":true", "\"x\":false");
        assert!(
            parse_kline(&forming, topic(UnderlyingType::Spot, MarketDataType::Kline)).is_none()
        );
    }

    #[test]
    fn an_irregular_venue_close_time_is_skipped() {
        let altered = SPOT_KLINE.replace("\"T\":1796203499999", "\"T\":1796203499000");
        assert!(
            parse_kline(&altered, topic(UnderlyingType::Spot, MarketDataType::Kline)).is_none()
        );
    }

    #[test]
    fn mark_price_uses_the_event_time_and_not_the_next_funding_time() {
        let topic = topic(UnderlyingType::Perpetual, MarketDataType::MarkPrice);
        let Some(MarketData::MarkPrice(price)) =
            parse_event(FUTURES_MARK_PRICE, topic).expect("a valid event")
        else {
            panic!("a mark price is expected");
        };
        assert_eq!(topic.instrument, price.instrument);
        assert_eq!(
            NonZeroU64::new(1_795_723_910_613_000_000).expect("not zero"),
            price.exchange_time_nanoseconds
        );
        assert_eq!(fixed("9131.72"), price.price);
        assert_eq!(
            RECEIVED_TIME_NANOSECONDS,
            price.latency_metric.kernel_receive_time_nanoseconds
        );
    }

    #[test]
    fn an_index_price_with_zero_next_funding_time_uses_event_time() {
        let event = FUTURES_MARK_PRICE.replace("\"T\":1795724700000", "\"T\":0");
        let topic = topic(UnderlyingType::Spot, MarketDataType::IndexPrice);
        let Some(MarketData::IndexPrice(price)) =
            parse_event(&event, topic).expect("a valid event")
        else {
            panic!("an index price is expected");
        };
        assert_eq!(
            NonZeroU64::new(1_795_723_910_613_000_000).expect("not zero"),
            price.exchange_time_nanoseconds
        );
    }

    #[test]
    fn index_price_reads_i_while_the_same_event_carries_the_mark_price_in_p() {
        let topic = topic(UnderlyingType::Perpetual, MarketDataType::IndexPrice);
        let Some(MarketData::IndexPrice(price)) =
            parse_event(FUTURES_MARK_PRICE, topic).expect("a valid event")
        else {
            panic!("an index price is expected");
        };
        assert_eq!(fixed("9131.60"), price.price);
        assert_eq!(
            NonZeroU64::new(1_795_723_910_613_000_000).expect("not zero"),
            price.exchange_time_nanoseconds
        );
    }

    #[test]
    fn a_spot_instruments_index_price_keeps_the_spot_instrument() {
        let topic = topic(UnderlyingType::Spot, MarketDataType::IndexPrice);
        let Some(MarketData::IndexPrice(price)) =
            parse_event(FUTURES_MARK_PRICE, topic).expect("a valid event")
        else {
            panic!("an index price is expected");
        };
        assert_eq!(topic.instrument, price.instrument);
    }

    const DEPTH_EVENT_TIME_MILLISECONDS: u64 = 1_792_881_786_571;
    const DEPTH_TRANSACTION_TIME_MILLISECONDS: u64 = 1_792_881_786_559;
    const DEPTH_UPDATE_ID: u64 = 7;

    fn depth_event(bid_count: usize, ask_count: usize) -> String {
        let bids: Vec<Value> = (0..bid_count)
            .map(|index| json!([(100 - index).to_string(), "1"]))
            .collect();
        let asks: Vec<Value> = (0..ask_count)
            .map(|index| json!([(101 + index).to_string(), "1"]))
            .collect();
        let data = json!({
            "e": "depthUpdate",
            "E": DEPTH_EVENT_TIME_MILLISECONDS,
            "T": DEPTH_TRANSACTION_TIME_MILLISECONDS,
            "s": "BTCUSDT",
            "U": 1,
            "u": DEPTH_UPDATE_ID,
            "pu": 0,
            "b": bids,
            "a": asks,
        });
        // `json!` sorts keys, so build the compact stream-first frame Binance sends; otherwise the
        // fast parser declines it and the depth path is never exercised.
        format!(r#"{{"stream":"btcusdt@depth10@100ms","data":{data}}}"#)
    }

    fn parse_depth(text: &str) -> OrderBook {
        let TextFrame::Depth { stream, data } =
            classify_text_frame(text).expect("a depth frame is expected to parse")
        else {
            panic!("a depth frame is expected");
        };
        assert_eq!("btcusdt@depth10@100ms", stream.as_ref());
        depth_event_to_order_book(
            topic(UnderlyingType::Perpetual, MarketDataType::OrderBook),
            &data,
            latency_metric(),
        )
    }

    #[test]
    fn futures_partial_depth_becomes_an_order_book() {
        let order_book = parse_depth(&depth_event(10, 10));
        assert_eq!(
            topic(UnderlyingType::Perpetual, MarketDataType::OrderBook).instrument,
            order_book.instrument
        );
        assert_eq!(10, order_book.bids().len());
        assert_eq!(10, order_book.asks().len());
        assert_eq!(fixed("100"), order_book.bids()[0].price);
        assert_eq!(fixed("91"), order_book.bids()[9].price);
        assert_eq!(fixed("101"), order_book.asks()[0].price);
        assert_eq!(fixed("110"), order_book.asks()[9].price);
        assert_eq!(fixed("1"), order_book.bids()[0].size);
        assert_eq!(
            Some(NonZeroU64::new(1_792_881_786_559_000_000).expect("the timestamp is not zero")),
            order_book.exchange_time_nanoseconds
        );
        assert_eq!(7, order_book.sequence);
        assert_eq!(
            RECEIVED_TIME_NANOSECONDS,
            order_book.latency_metric.kernel_receive_time_nanoseconds
        );
    }

    #[test]
    #[should_panic(expected = "serde_json cannot parse the frame either")]
    fn a_diff_depth_stream_is_not_read_as_a_snapshot() {
        let diff = depth_event(1, 1).replace("btcusdt@depth10@100ms", "btcusdt@depth@100ms");
        let _ = classify_text_frame(&diff);
    }

    #[test]
    fn a_live_futures_depth_frame_parses_into_ten_levels() {
        assert!(parse_compact_depth(LIVE_FUTURES_DEPTH).is_some());
        let order_book = parse_depth(LIVE_FUTURES_DEPTH);
        assert_eq!(10, order_book.bids().len());
        assert_eq!(10, order_book.asks().len());
        assert_eq!(fixed("60726.20"), order_book.bids()[0].price);
        assert_eq!(fixed("60724.80"), order_book.bids()[9].price);
        assert_eq!(fixed("60726.30"), order_book.asks()[0].price);
        assert_eq!(fixed("60727.70"), order_book.asks()[9].price);
        assert_eq!(12_250_879_517_064, order_book.sequence);
        assert_eq!(
            Some(NonZeroU64::new(1_795_723_910_611_000_000).expect("the timestamp is not zero")),
            order_book.exchange_time_nanoseconds
        );
    }

    #[test]
    fn levels_beyond_the_first_ten_are_dropped() {
        let order_book = parse_depth(&depth_event(12, 3));
        assert_eq!(10, order_book.bids().len());
        assert_eq!(fixed("91"), order_book.bids()[9].price);
        assert_eq!(3, order_book.asks().len());
    }

    #[test]
    fn order_book_topics_are_not_trade_events() {
        let error = event_to_market_data(
            topic(UnderlyingType::Perpetual, MarketDataType::OrderBook),
            &EventData::default(),
            latency_metric(),
        )
        .expect_err("an order book topic has no trade event");
        assert!(error.to_string().contains("depth event"), "{error}");
    }

    #[test]
    fn depth_without_a_transaction_time_is_refused() {
        let text = depth_event(1, 1).replace("\"T\":1792881786559,", "");
        assert!(classify_text_frame(&text).is_err());
    }

    #[test]
    fn depth_with_a_zero_transaction_time_is_refused() {
        let text = depth_event(1, 1).replace("\"T\":1792881786559", "\"T\":0");
        assert!(classify_text_frame(&text).is_err());
    }

    #[test]
    fn depth_without_a_final_update_id_is_refused() {
        let text = depth_event(1, 1).replace("\"u\":7", "\"x\":7");
        assert!(classify_text_frame(&text).is_err());
    }

    #[test]
    fn a_depth_frame_without_data_is_refused() {
        let text = r#"{"stream":"btcusdt@depth10@100ms"}"#;
        assert!(classify_text_frame(text).is_err());
    }

    #[test]
    fn unusual_depth_frames_take_the_serde_fallback() {
        let spaced = depth_event(2, 2).replace("{\"stream\"", "{ \"stream\"");
        let order_book = parse_depth(&spaced);
        assert_eq!(2, order_book.bids().len());
    }

    /// Both paths turn `text` into the same market data, or the fast path declines it.
    fn assert_paths_agree(text: &str, topic: Topic) {
        let fast_option = parse_compact_event(text).map(|(stream, data)| {
            (
                stream.to_owned(),
                format!(
                    "{:?}",
                    event_to_market_data(topic, &data, latency_metric()).ok()
                ),
            )
        });
        let Ok(TextFrame::Event { stream, data }) = parse_with_serde(text) else {
            assert!(
                fast_option.is_none(),
                "the fast path read what serde refuses: {text}"
            );
            return;
        };
        let slow = (
            stream.into_owned(),
            format!(
                "{:?}",
                event_to_market_data(topic, &data, latency_metric()).ok()
            ),
        );
        if let Some(fast) = fast_option {
            assert_eq!(slow, fast, "{text}");
        }
    }

    #[test]
    fn compact_events_take_the_fast_path_and_match_serde() {
        let bbo = topic(UnderlyingType::Perpetual, MarketDataType::Bbo);
        let trade = topic(UnderlyingType::Perpetual, MarketDataType::Trade);
        let aggregate_trade = topic(UnderlyingType::Perpetual, MarketDataType::AggregateTrade);
        for (text, topic) in [
            (FUTURES_BOOK_TICKER, bbo),
            (SPOT_BOOK_TICKER, bbo),
            (FUTURES_TRADE, trade),
            (FUTURES_AGGREGATE_TRADE, aggregate_trade),
        ] {
            assert!(parse_compact_event(text).is_some(), "{text}");
            assert_paths_agree(text, topic);
        }
        let reordered = r#"{"stream":"btcusdt@trade","data":{"m":false,"X":"MARKET","q":"2","p":"3","t":4,"T":5,"extra":null}}"#;
        let (_, data) =
            parse_compact_event(reordered).expect("reordered keys stay on the fast path");
        let Some(MarketData::Trade(parsed)) =
            event_to_market_data(trade, &data, latency_metric()).expect("a valid trade")
        else {
            panic!("a trade is expected");
        };
        assert_eq!(
            (fixed("3"), fixed("2"), Side::Buy, 4),
            (
                parsed.price,
                parsed.size,
                parsed.taker_side,
                parsed.sequence
            )
        );
        assert_paths_agree(reordered, trade);
    }

    #[test]
    fn unusual_frames_fall_back_to_serde() {
        let trade = topic(UnderlyingType::Perpetual, MarketDataType::Trade);
        let unusual = [
            FUTURES_TRADE.replace(",\"data\"", ", \"data\""),
            FUTURES_TRADE.replace("\"p\":\"80570.70\"", "\"p\": \"80570.70\""),
            FUTURES_TRADE.replace("\"X\":\"MARKET\"", "\"X\":\"MAR\\u004bET\""),
            FUTURES_TRADE.replace("btcusdt@trade", "btcusdt\\u0040trade"),
            FUTURES_TRADE.replace("\"st\":1", "\"st\":{\"nested\":1}"),
            FUTURES_TRADE.replace("\"st\":1", "\"st\":[1,2]"),
            FUTURES_TRADE.replace("\"t\":550507694", "\"t\":null"),
            FUTURES_TRADE.replace("\"m\":true", "\"m\":1"),
            FUTURES_TRADE.replace("}}", "} }"),
            format!("{FUTURES_TRADE} "),
            r#"{"stream":"btcusdt@trade","data":{}}"#.to_owned(),
            r#"{"stream":"btcusdt@trade","data":{"p"}}"#.to_owned(),
            r#"{"stream":"btcusdt@trade","data":{"p":"#.to_owned(),
            r#"{"result":null,"id":7}"#.to_owned(),
        ];
        for text in &unusual {
            assert!(parse_compact_event(text).is_none(), "{text}");
            assert_paths_agree(text, trade);
        }
        let Ok(TextFrame::Event { data, .. }) = classify_text_frame(&unusual[2]) else {
            panic!("serde is expected to read the escaped frame");
        };
        assert_eq!(Some("MARKET"), data.order_type.as_deref());
    }

    #[test]
    fn missing_field_is_reported() {
        let topic = topic(UnderlyingType::Spot, MarketDataType::Bbo);
        let error = parse_event(&SPOT_BOOK_TICKER.replace("\"A\"", "\"Z\""), topic)
            .expect_err("a BBO without ask size is expected to fail");
        assert_eq!("missing field A", error.to_string());
    }

    #[test]
    fn responses_carry_their_id_and_error() {
        let TextFrame::Response(Response {
            id: id_option,
            error: error_option,
        }) = classify_text_frame(r#"{"result":null,"id":7}"#).expect("a valid response")
        else {
            panic!("a response is expected");
        };
        assert_eq!(Some(7), id_option);
        assert!(error_option.is_none());

        let TextFrame::Response(Response {
            id: id_option,
            error: error_option,
        }) = classify_text_frame(
            r#"{"error":{"code":3,"msg":"Invalid JSON: expected ident at line 1 column 2"}}"#,
        )
        .expect("a valid response")
        else {
            panic!("a response is expected");
        };
        assert_eq!(None, id_option);
        assert_eq!(
            "code 3: Invalid JSON: expected ident at line 1 column 2",
            error_option.expect("an error").to_string()
        );
    }

    #[test]
    fn server_shutdown_is_classified() {
        assert!(matches!(
            classify_text_frame(r#"{"e":"serverShutdown"}"#).expect("a shutdown frame"),
            TextFrame::ServerShutdown
        ));
    }

    #[test]
    fn acknowledgements_take_the_fast_path() {
        assert_eq!(
            Some(7),
            parse_compact_acknowledgement(r#"{"result":null,"id":7}"#)
        );
        for unusual in [
            r#"{"result": null,"id":7}"#,
            r#"{"result":null,"id":7} "#,
            r#"{"result":null,"id":-7}"#,
            r#"{"result":[],"id":7}"#,
            r#"{"error":{"code":2,"msg":"Invalid request"},"id":7}"#,
        ] {
            assert_eq!(None, parse_compact_acknowledgement(unusual), "{unusual}");
        }
        let TextFrame::Response(Response {
            id: id_option,
            error: error_option,
        }) = classify_text_frame(r#"{"result": null,"id":7}"#).expect("serde reads it")
        else {
            panic!("a response is expected");
        };
        assert_eq!((Some(7), true), (id_option, error_option.is_none()));
    }

    #[test]
    #[should_panic(expected = "serde_json cannot parse the frame either")]
    fn an_unknown_json_object_is_fatal() {
        let _ = classify_text_frame("{}");
    }

    #[test]
    #[should_panic(expected = "serde_json cannot parse the frame either")]
    fn non_json_text_is_fatal() {
        let _ = classify_text_frame("not json");
    }

    #[test]
    fn requests_serialize_as_binance_expects() {
        let streams = ["btcusdt@trade".to_owned()];
        let request = Request {
            method: "SUBSCRIBE",
            params: &streams,
            id: 1,
        };
        assert_eq!(
            r#"{"method":"SUBSCRIBE","params":["btcusdt@trade"],"id":1}"#,
            serde_json::to_string(&request).expect("serializing is expected to not fail")
        );
    }

    #[test]
    fn buyer_as_maker_means_seller_took() {
        assert_eq!(Side::Sell, taker_side(true));
        assert_eq!(Side::Buy, taker_side(false));
    }
}
