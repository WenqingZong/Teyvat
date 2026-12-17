//! How topics map onto Binance endpoints and stream names.

// The symbol spelling is Binance connector knowledge, like the channel and endpoint spelling.
// `exchangeInfo` returns the same symbol, which `instrument_rules::build_rules` checks before
// anything is subscribed.

use std::str::from_utf8;

use super::endpoint::BinanceEndpoint;
use layline::types::{Currency, Instrument, MarketDataType, Topic, UnderlyingType};

/// Room for the longest symbol plus channel, so per-frame names need no allocation.
pub(super) const STREAM_NAME_CAPACITY: usize = 64;
pub(super) const SBE_BEST_BID_ASK_CHANNEL: &str = "bestBidAsk";
pub(super) const SBE_DEPTH_CHANNEL: &str = "depth";
pub(super) const TRADE_CHANNEL: &str = "trade";
const BOOK_TICKER_CHANNEL: &str = "bookTicker";
const AGGREGATE_TRADE_CHANNEL: &str = "aggTrade";
const MARK_PRICE_CHANNEL: &str = "markPrice@1s";
/// The one interval this system trades, so `Kline` has no interval field.
pub(super) const KLINE_CHANNEL: &str = "kline_5m";
/// The perpetual partial-depth stream; `message.rs` matches it exactly to read whole levels.
pub(super) const FUTURES_DEPTH_CHANNEL: &str = "depth10@100ms";

/// The endpoint and stream `topic` needs. Binance accepts any stream name on any path and then
/// sends nothing, so this mapping must stay under test.
pub(super) fn route(topic: &Topic) -> (BinanceEndpoint, String) {
    let (endpoint, channel) = match (topic.instrument.underlying_type, topic.market_data_type) {
        (UnderlyingType::Spot, MarketDataType::Bbo) => {
            (BinanceEndpoint::SpotSbe, SBE_BEST_BID_ASK_CHANNEL)
        }
        (UnderlyingType::Spot, MarketDataType::Trade | MarketDataType::AggregateTrade) => {
            (BinanceEndpoint::SpotSbe, TRADE_CHANNEL)
        }
        (UnderlyingType::Spot, MarketDataType::OrderBook) => {
            (BinanceEndpoint::SpotSbe, SBE_DEPTH_CHANNEL)
        }
        // Spot klines are JSON-only; the SBE streams do not carry them.
        (UnderlyingType::Spot, MarketDataType::Kline) => (BinanceEndpoint::SpotJson, KLINE_CHANNEL),
        // A strategy's config never asks for this; the venue has no such stream.
        (UnderlyingType::Spot, MarketDataType::MarkPrice) => {
            unreachable!("spot has no mark price")
        }
        (UnderlyingType::Spot, MarketDataType::IndexPrice) => {
            (BinanceEndpoint::FuturesMarket, MARK_PRICE_CHANNEL)
        }
        (UnderlyingType::Perpetual, MarketDataType::Bbo) => {
            (BinanceEndpoint::FuturesPublic, BOOK_TICKER_CHANNEL)
        }
        (UnderlyingType::Perpetual, MarketDataType::Trade) => {
            (BinanceEndpoint::FuturesPublic, TRADE_CHANNEL)
        }
        (UnderlyingType::Perpetual, MarketDataType::AggregateTrade) => {
            (BinanceEndpoint::FuturesMarket, AGGREGATE_TRADE_CHANNEL)
        }
        (UnderlyingType::Perpetual, MarketDataType::OrderBook) => {
            (BinanceEndpoint::FuturesPublic, FUTURES_DEPTH_CHANNEL)
        }
        (UnderlyingType::Perpetual, MarketDataType::MarkPrice | MarketDataType::IndexPrice) => {
            (BinanceEndpoint::FuturesMarket, MARK_PRICE_CHANNEL)
        }
        (UnderlyingType::Perpetual, MarketDataType::Kline) => {
            (BinanceEndpoint::FuturesMarket, KLINE_CHANNEL)
        }
    };
    // A spot instrument's index price comes from its perpetual's stream, so a stock's spot index
    // uses `AAPLUSDT`, not the spot bStock spelling `AAPLBUSDT`.
    let instrument = match (topic.instrument.underlying_type, topic.market_data_type) {
        (UnderlyingType::Spot, MarketDataType::IndexPrice) => Instrument {
            underlying_type: UnderlyingType::Perpetual,
            ..topic.instrument
        },
        _ => topic.instrument,
    };
    let symbol = venue_symbol(instrument).to_lowercase();
    (endpoint, format!("{symbol}@{channel}"))
}

/// How the venue spells the instrument. A stock's spot pair is its bStock: `AAPL-USDT-SPOT` is
/// `AAPLBUSDT`, while `AAPL-USDT-PERP` is `AAPLUSDT`.
pub(super) fn venue_symbol(instrument: Instrument) -> String {
    let Instrument {
        base,
        quote,
        underlying_type,
        ..
    } = instrument;
    let base = match (underlying_type, base) {
        (UnderlyingType::Spot, base) if is_stock_currency(base) => format!("{base}B"),
        _ => base.to_string(),
    };
    format!("{base}{quote}")
}

/// Binance lists a stock's spot market as a bStock: the base asset gets a `B` suffix, while the
/// perpetual keeps the plain ticker.
fn is_stock_currency(currency: Currency) -> bool {
    matches!(
        currency,
        Currency::Aaoi
            | Currency::Aapl
            | Currency::Alab
            | Currency::Amat
            | Currency::Amd
            | Currency::Amzn
            | Currency::Ant
            | Currency::App
            | Currency::Arm
            | Currency::Asml
            | Currency::Asts
            | Currency::Avgo
            | Currency::Axti
            | Currency::Baba
            | Currency::Be
            | Currency::Bito
            | Currency::Bmnr
            | Currency::Bnc
            | Currency::Cbrs
            | Currency::Cohr
            | Currency::Coin
            | Currency::Cost
            | Currency::Crcl
            | Currency::Crdo
            | Currency::Crwd
            | Currency::Crwv
            | Currency::Cxmt
            | Currency::Dell
            | Currency::Djt
            | Currency::Dram
            | Currency::Ewt
            | Currency::Ewy
            | Currency::Flnc
            | Currency::Gigadev
            | Currency::Glw
            | Currency::Googl
            | Currency::Hk0700
            | Currency::Hk1810
            | Currency::Hood
            | Currency::Hyundai
            | Currency::Ibm
            | Currency::Intc
            | Currency::Intw
            | Currency::Iren
            | Currency::Koru
            | Currency::Kstr
            | Currency::Lite
            | Currency::Lly
            | Currency::Lrcx
            | Currency::Meta
            | Currency::Minimax
            | Currency::Mrna
            | Currency::Mrvl
            | Currency::Msft
            | Currency::Mstr
            | Currency::Mstu
            | Currency::Mu
            | Currency::Muu
            | Currency::Mvll
            | Currency::Nbis
            | Currency::Nflx
            | Currency::Nvda
            | Currency::Nvdl
            | Currency::Onds
            | Currency::Orcl
            | Currency::Panw
            | Currency::Pltr
            | Currency::Qcom
            | Currency::Qqq
            | Currency::Ram
            | Currency::Rklb
            | Currency::Samsung
            | Currency::Shaz
            | Currency::Skdd
            | Currency::Skhy
            | Currency::Skhynix
            | Currency::Skuu
            | Currency::Smci
            | Currency::Sndk
            | Currency::Snxx
            | Currency::Soxl
            | Currency::Soxs
            | Currency::Spcx
            | Currency::Spy
            | Currency::Sqqq
            | Currency::Strc
            | Currency::Stxx
            | Currency::Tencent
            | Currency::Tqqq
            | Currency::Tsla
            | Currency::Tsm
            | Currency::Ttwo
            | Currency::Unitree
            | Currency::Usar
            | Currency::Uvxy
            | Currency::Wdc
            | Currency::Zhipu
            | Currency::Zhongji
    )
}

/// The stream name of an SBE event, which carries its symbol but not its stream. Written into `buffer`,
/// since it runs for every frame; `None` if it does not fit.
pub(super) fn sbe_stream_name<'a>(
    symbol: &str,
    channel: &str,
    buffer: &'a mut [u8; STREAM_NAME_CAPACITY],
) -> Option<&'a str> {
    let symbol_length = symbol.len();
    let name = buffer.get_mut(..symbol_length + 1 + channel.len())?;
    let (symbol_part, channel_part) = name.split_at_mut(symbol_length);
    symbol_part.copy_from_slice(symbol.as_bytes());
    symbol_part.make_ascii_lowercase();
    channel_part[0] = b'@';
    channel_part[1..].copy_from_slice(channel.as_bytes());
    from_utf8(name).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use layline::types::{Exchange, Instrument, KLINE_INTERVAL_MINUTES};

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

    fn stock_topic(underlying_type: UnderlyingType, market_data_type: MarketDataType) -> Topic {
        Topic {
            instrument: Instrument {
                exchange: Exchange::Binance,
                base: Currency::Aapl,
                quote: Currency::Usdt,
                underlying_type,
            },
            market_data_type,
        }
    }

    #[test]
    fn topics_map_to_endpoints() {
        let cases = [
            (
                UnderlyingType::Spot,
                MarketDataType::Bbo,
                BinanceEndpoint::SpotSbe,
            ),
            (
                UnderlyingType::Spot,
                MarketDataType::Trade,
                BinanceEndpoint::SpotSbe,
            ),
            (
                UnderlyingType::Spot,
                MarketDataType::AggregateTrade,
                BinanceEndpoint::SpotSbe,
            ),
            (
                UnderlyingType::Perpetual,
                MarketDataType::Bbo,
                BinanceEndpoint::FuturesPublic,
            ),
            (
                UnderlyingType::Perpetual,
                MarketDataType::Trade,
                BinanceEndpoint::FuturesPublic,
            ),
            (
                UnderlyingType::Perpetual,
                MarketDataType::AggregateTrade,
                BinanceEndpoint::FuturesMarket,
            ),
            (
                UnderlyingType::Spot,
                MarketDataType::OrderBook,
                BinanceEndpoint::SpotSbe,
            ),
            (
                UnderlyingType::Perpetual,
                MarketDataType::OrderBook,
                BinanceEndpoint::FuturesPublic,
            ),
            (
                UnderlyingType::Spot,
                MarketDataType::IndexPrice,
                BinanceEndpoint::FuturesMarket,
            ),
            (
                UnderlyingType::Spot,
                MarketDataType::Kline,
                BinanceEndpoint::SpotJson,
            ),
            (
                UnderlyingType::Perpetual,
                MarketDataType::Kline,
                BinanceEndpoint::FuturesMarket,
            ),
            (
                UnderlyingType::Perpetual,
                MarketDataType::MarkPrice,
                BinanceEndpoint::FuturesMarket,
            ),
            (
                UnderlyingType::Perpetual,
                MarketDataType::IndexPrice,
                BinanceEndpoint::FuturesMarket,
            ),
        ];
        for (underlying_type, market_data_type, endpoint) in cases {
            assert_eq!(endpoint, route(&topic(underlying_type, market_data_type)).0);
        }
    }

    #[test]
    fn stock_tokens_are_spelled_with_a_b_only_on_spot() {
        let spot = stock_topic(UnderlyingType::Spot, MarketDataType::Bbo);
        assert_eq!("AAPLBUSDT", venue_symbol(spot.instrument));
        let soxl_spot = Topic {
            instrument: Instrument {
                base: Currency::Soxl,
                ..spot.instrument
            },
            ..spot
        };
        assert_eq!("SOXLBUSDT", venue_symbol(soxl_spot.instrument));
        let soxl_perpetual = Topic {
            instrument: Instrument {
                underlying_type: UnderlyingType::Perpetual,
                ..soxl_spot.instrument
            },
            ..soxl_spot
        };
        assert_eq!("SOXLUSDT", venue_symbol(soxl_perpetual.instrument));
        let perpetual = stock_topic(UnderlyingType::Perpetual, MarketDataType::Bbo);
        assert_eq!("AAPLUSDT", venue_symbol(perpetual.instrument));
        let bitcoin = topic(UnderlyingType::Spot, MarketDataType::Bbo);
        assert_eq!("BTCUSDT", venue_symbol(bitcoin.instrument));
    }

    #[test]
    fn stream_names_follow_binance_spelling() {
        assert_eq!(format!("kline_{KLINE_INTERVAL_MINUTES}m"), KLINE_CHANNEL);
        let (spot_endpoint, spot_bbo) = route(&topic(UnderlyingType::Spot, MarketDataType::Bbo));
        assert_eq!(BinanceEndpoint::SpotSbe, spot_endpoint);
        assert_eq!("btcusdt@bestBidAsk", spot_bbo);
        let (_, spot_trade) = route(&topic(UnderlyingType::Spot, MarketDataType::Trade));
        assert_eq!("btcusdt@trade", spot_trade);
        assert_eq!(
            spot_trade,
            route(&topic(UnderlyingType::Spot, MarketDataType::AggregateTrade)).1
        );
        let mut buffer = [0; STREAM_NAME_CAPACITY];
        assert_eq!(
            Some(spot_bbo.as_str()),
            sbe_stream_name("BTCUSDT", SBE_BEST_BID_ASK_CHANNEL, &mut buffer)
        );
        assert_eq!(
            Some(spot_trade.as_str()),
            sbe_stream_name("BTCUSDT", TRADE_CHANNEL, &mut buffer)
        );
        assert_eq!(
            None,
            sbe_stream_name(
                &"X".repeat(STREAM_NAME_CAPACITY),
                TRADE_CHANNEL,
                &mut buffer
            )
        );
        assert_eq!(
            "btcusdt@bookTicker",
            route(&topic(UnderlyingType::Perpetual, MarketDataType::Bbo)).1
        );
        assert_eq!(
            "btcusdt@trade",
            route(&topic(UnderlyingType::Perpetual, MarketDataType::Trade)).1
        );
        assert_eq!(
            "btcusdt@aggTrade",
            route(&topic(
                UnderlyingType::Perpetual,
                MarketDataType::AggregateTrade
            ))
            .1
        );
        assert_eq!(
            "btcusdt@depth",
            route(&topic(UnderlyingType::Spot, MarketDataType::OrderBook)).1
        );
        assert_eq!(
            "btcusdt@depth10@100ms",
            route(&topic(UnderlyingType::Perpetual, MarketDataType::OrderBook)).1
        );
        assert_eq!(
            "btcusdt@markPrice@1s",
            route(&topic(UnderlyingType::Spot, MarketDataType::IndexPrice)).1
        );
        assert_eq!(
            "btcusdt@markPrice@1s",
            route(&topic(UnderlyingType::Perpetual, MarketDataType::MarkPrice)).1
        );
        assert_eq!(
            "btcusdt@kline_5m",
            route(&topic(UnderlyingType::Spot, MarketDataType::Kline)).1
        );
        assert_eq!(
            "btcusdt@kline_5m",
            route(&topic(UnderlyingType::Perpetual, MarketDataType::Kline)).1
        );
        assert_eq!(
            "aaplbusdt@kline_5m",
            route(&stock_topic(UnderlyingType::Spot, MarketDataType::Kline)).1
        );
        assert_eq!(
            "aaplusdt@kline_5m",
            route(&stock_topic(
                UnderlyingType::Perpetual,
                MarketDataType::Kline
            ))
            .1
        );
        assert_eq!(
            "btcusdt@markPrice@1s",
            route(&topic(
                UnderlyingType::Perpetual,
                MarketDataType::IndexPrice
            ))
            .1
        );
        assert_eq!(
            "aaplbusdt@bestBidAsk",
            route(&stock_topic(UnderlyingType::Spot, MarketDataType::Bbo)).1
        );
        assert_eq!(
            "aaplusdt@bookTicker",
            route(&stock_topic(UnderlyingType::Perpetual, MarketDataType::Bbo)).1
        );
        assert_eq!(
            "aaplusdt@depth10@100ms",
            route(&stock_topic(
                UnderlyingType::Perpetual,
                MarketDataType::OrderBook
            ))
            .1
        );
        // The bStock spot pair `AAPLBUSDT` has no mark-price stream; its perpetual `AAPLUSDT` does.
        assert_eq!(
            "aaplusdt@markPrice@1s",
            route(&stock_topic(
                UnderlyingType::Spot,
                MarketDataType::IndexPrice
            ))
            .1
        );
        assert_eq!(
            "aaplusdt@markPrice@1s",
            route(&stock_topic(
                UnderlyingType::Perpetual,
                MarketDataType::MarkPrice
            ))
            .1
        );
    }

    #[test]
    #[should_panic(expected = "spot has no mark price")]
    fn spot_mark_price_has_no_stream() {
        route(&topic(UnderlyingType::Spot, MarketDataType::MarkPrice));
    }
}
