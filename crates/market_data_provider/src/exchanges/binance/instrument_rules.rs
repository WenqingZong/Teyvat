//! Fetches Binance's `exchangeInfo` for the instruments a strategy asks for.

use std::collections::HashSet;
use std::str::FromStr;

use anyhow::{Context, Result};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tracing::{info, warn};
use url::Url;

use super::endpoint::exchange_info;
use super::venue_stream::venue_symbol;
use crate::utils::to_pretty_json;
use layline::rate_limit::RateLimiter;
use layline::rest::RestClient;
use layline::types::{Instrument, InstrumentRule, InstrumentRules, UnderlyingType};

const TRADING_STATUS: &str = "TRADING";
/// Temporary halts/breaks: subscribing now means the first event arrives when trading resumes.
const HALT_STATUS: &str = "HALT";
const BREAK_STATUS: &str = "BREAK";
/// USDⓈ-M futures use TRADING_HALT for a temporary halt.
const TRADING_HALT_STATUS: &str = "TRADING_HALT";
/// Fetches the rules of `instruments`, which must all be Binance instruments. A requested
/// instrument the response does not list, or lists as not trading, is a configuration error and
/// panics; a failed HTTP request is returned to the caller, which decides whether the request
/// fails or a refresh backs off.
///
/// `R` is generic only because `exchanges/mod.rs` dispatches over `R: RateLimiter` and Rust
/// requires the whole call chain to take the same type; Binance calls always arrive with
/// `RestClient<FixedWindow>`.
pub(crate) async fn fetch_instrument_rules<R: RateLimiter>(
    rest_client: &RestClient<R>,
    demo: bool,
    instruments: &HashSet<Instrument>,
) -> Result<InstrumentRules> {
    let mut rules = InstrumentRules::new();
    for underlying_type in [UnderlyingType::Spot, UnderlyingType::Perpetual] {
        let same_type: HashSet<Instrument> = instruments
            .iter()
            .filter(|instrument| instrument.underlying_type == underlying_type)
            .copied()
            .collect();
        if same_type.is_empty() {
            continue;
        }
        rules.extend(
            rules_from_exchange_info(rest_client, demo, underlying_type, &same_type).await?,
        );
    }
    Ok(rules)
}

/// Sends one `exchangeInfo` request and turns the answer into rules for `instruments`. Spot filters
/// the request by symbol; futures has no such filter and lists every symbol (about 905 KiB). So
/// neither answer is logged whole: `build_rules` logs the object of each requested instrument.
async fn rules_from_exchange_info<R: RateLimiter>(
    rest_client: &RestClient<R>,
    demo: bool,
    underlying_type: UnderlyingType,
    instruments: &HashSet<Instrument>,
) -> Result<InstrumentRules> {
    let endpoint = exchange_info(demo, underlying_type);
    let endpoint_url = endpoint.url;
    let mut url = Url::parse(endpoint_url).expect("the exchange info URLs are valid");
    if underlying_type == UnderlyingType::Spot {
        let symbols =
            serde_json::to_string(&symbols(instruments)).expect("a list of strings is valid JSON");
        url.query_pairs_mut().append_pair("symbols", &symbols);
    }
    log_request(&url, instruments);
    let response = rest_client
        .get(endpoint.host, endpoint.weight, &url)
        .await
        .with_context(|| format!("request to {url} failed"))?;
    let status = response.status();
    info!("{endpoint_url} answered {status}");
    let response = response
        .error_for_status()
        .with_context(|| format!("{url} refused the request"))?;
    let exchange_info: Value = response
        .json()
        .await
        .with_context(|| format!("{url} returned unexpected JSON"))?;
    let listed = exchange_info["symbols"].as_array().map_or(0, Vec::len);
    info!("{endpoint_url} listed {listed} symbols");
    Ok(build_rules(instruments, &exchange_info, endpoint_url))
}

/// Logs a request the way `jq` prints it. `symbols` is the spot endpoint's query parameter and,
/// since the futures endpoint has no such filter, what the provider looks for in the full answer.
fn log_request(url: &Url, instruments: &HashSet<Instrument>) {
    let request = json!({
        "method": "GET",
        "url": url.as_str(),
        "symbols": symbols(instruments),
    });
    let pretty = to_pretty_json(&request);
    info!("requesting:\n{pretty}");
}

/// The venue symbols of `instruments`, sorted so a log line does not move between runs.
fn symbols(instruments: &HashSet<Instrument>) -> Vec<String> {
    let mut symbols: Vec<String> = instruments
        .iter()
        .map(|instrument| venue_symbol(*instrument))
        .collect();
    symbols.sort();
    symbols
}

/// Parses one `exchangeInfo` answer into rules, logging the object of every instrument it matches.
fn build_rules(
    instruments: &HashSet<Instrument>,
    exchange_info: &Value,
    endpoint: &str,
) -> InstrumentRules {
    let symbols = exchange_info["symbols"]
        .as_array()
        .expect("exchangeInfo has a symbols array");
    let mut ordered: Vec<Instrument> = instruments.iter().copied().collect();
    ordered.sort_by_cached_key(|instrument| venue_symbol(*instrument));
    let mut rules = InstrumentRules::new();
    for instrument in ordered {
        let exchange_symbol = venue_symbol(instrument);
        // The strategy requested this instrument, or needs its perpetual for a spot index price;
        // when the exchange does not return it, the configuration is wrong. Fail fast and name it.
        let symbol = symbols
            .iter()
            .find(|symbol| symbol["symbol"].as_str() == Some(exchange_symbol.as_str()))
            .unwrap_or_else(|| panic!("Binance did not return {exchange_symbol} for {instrument}"));
        let pretty = to_pretty_json(symbol);
        info!("{instrument} from {endpoint}:\n{pretty}");
        if instrument.underlying_type == UnderlyingType::Perpetual {
            let actual = symbol["underlyingType"].as_str().unwrap_or("<missing>");
            let is_stock = instrument.base.is_stock_currency();
            if is_stock && actual == "PREMARKET" {
                warn!(
                    "{exchange_symbol} for {instrument} has underlyingType PREMARKET; accepting it as a stock underlying"
                );
            }
            let matches = if is_stock {
                actual == "EQUITY" || actual.ends_with("_EQUITY") || actual == "PREMARKET"
            } else {
                actual == "COIN"
            };
            if !matches {
                let expected = if is_stock {
                    "EQUITY, *_EQUITY or PREMARKET"
                } else {
                    "COIN"
                };
                panic!(
                    "Binance {exchange_symbol} for {instrument} has underlyingType {actual:?}, expected {expected}: the subscribed instrument resolved to a different underlying class"
                );
            }
        }
        let status = symbol["status"]
            .as_str()
            .expect("an exchange info symbol has a status");
        if !matches!(
            status,
            TRADING_STATUS | HALT_STATUS | BREAK_STATUS | TRADING_HALT_STATUS
        ) {
            panic!("{exchange_symbol} is not tradable: status {status}");
        }
        let filters = symbol["filters"]
            .as_array()
            .expect("an exchange info symbol has filters");
        let price_filter = filters
            .iter()
            .find(|filter| filter["filterType"] == "PRICE_FILTER")
            .expect("a symbol has a PRICE_FILTER");
        let lot_size_filter = filters
            .iter()
            .find(|filter| filter["filterType"] == "LOT_SIZE")
            .expect("a symbol has a LOT_SIZE");
        let minimum_notional = filters
            .iter()
            .find(|filter| filter["filterType"] == "NOTIONAL")
            .and_then(|filter| filter["minNotional"].as_str())
            .or_else(|| {
                filters
                    .iter()
                    .find(|filter| filter["filterType"] == "MIN_NOTIONAL")
                    .and_then(|filter| filter["notional"].as_str())
            })
            .expect("a symbol has a NOTIONAL or MIN_NOTIONAL filter");
        rules.insert(
            instrument,
            InstrumentRule {
                exchange_symbol: symbol["symbol"]
                    .as_str()
                    .expect("an exchange info symbol has a symbol")
                    .to_owned(),
                price_step: decimal(
                    price_filter["tickSize"]
                        .as_str()
                        .expect("PRICE_FILTER has tickSize"),
                ),
                quantity_step: decimal(
                    lot_size_filter["stepSize"]
                        .as_str()
                        .expect("LOT_SIZE has stepSize"),
                ),
                minimum_quantity: decimal(
                    lot_size_filter["minQty"]
                        .as_str()
                        .expect("LOT_SIZE has minQty"),
                ),
                minimum_notional_size: decimal(minimum_notional),
            },
        );
    }
    rules
}

fn decimal(text: &str) -> Decimal {
    Decimal::from_str(text).unwrap_or_else(|error| panic!("{text:?} is not a decimal: {error}"))
}

#[cfg(test)]
mod tests {
    use rust_decimal::dec;
    use serde_json::json;

    use super::*;
    use layline::types::{Currency, Exchange};

    fn instrument(base: Currency, underlying_type: UnderlyingType) -> Instrument {
        Instrument {
            exchange: Exchange::Binance,
            base,
            quote: Currency::Usdt,
            underlying_type,
        }
    }

    fn endpoint() -> &'static str {
        exchange_info(false, UnderlyingType::Spot).url
    }

    fn filters(notional_filter: Value) -> Value {
        json!([
            {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
            {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
            notional_filter,
        ])
    }

    #[test]
    fn rules_are_read_from_the_matching_symbol() {
        let exchange_info = json!({
            "symbols": [{
                "symbol": "AAPLBUSDT",
                "status": "TRADING",
                "filters": filters(json!({"filterType": "NOTIONAL", "minNotional": "5"})),
            }],
        });
        let stock = instrument(Currency::Aapl, UnderlyingType::Spot);
        let rules = build_rules(&HashSet::from([stock]), &exchange_info, endpoint());
        assert_eq!(
            InstrumentRule {
                exchange_symbol: "AAPLBUSDT".to_owned(),
                price_step: dec!(0.01),
                quantity_step: dec!(0.001),
                minimum_quantity: dec!(0.001),
                minimum_notional_size: dec!(5),
            },
            rules[&stock]
        );
    }

    #[test]
    fn futures_use_min_notional() {
        let exchange_info = json!({
            "symbols": [{
                "symbol": "GOOGLUSDT",
                "status": "TRADING",
                "underlyingType": "EQUITY",
                "filters": filters(json!({"filterType": "MIN_NOTIONAL", "notional": "5"})),
            }],
        });
        let stock = instrument(Currency::Googl, UnderlyingType::Perpetual);
        let rules = build_rules(&HashSet::from([stock]), &exchange_info, endpoint());
        assert_eq!(dec!(5), rules[&stock].minimum_notional_size);
    }

    #[test]
    fn a_regional_equity_underlying_is_accepted() {
        let exchange_info = json!({
            "symbols": [{
                "symbol": "HK0700USDT",
                "status": "TRADING",
                "underlyingType": "HK_EQUITY",
                "filters": filters(json!({"filterType": "MIN_NOTIONAL", "notional": "5"})),
            }],
        });
        let stock = instrument(Currency::Hk0700, UnderlyingType::Perpetual);
        let rules = build_rules(&HashSet::from([stock]), &exchange_info, endpoint());
        assert_eq!(dec!(5), rules[&stock].minimum_notional_size);
    }

    #[test]
    fn a_premarket_stock_underlying_is_accepted() {
        let exchange_info = json!({
            "symbols": [{
                "symbol": "SPCXUSDT",
                "status": "TRADING",
                "underlyingType": "PREMARKET",
                "filters": filters(json!({"filterType": "MIN_NOTIONAL", "notional": "5"})),
            }],
        });
        let stock = instrument(Currency::Spcx, UnderlyingType::Perpetual);
        let rules = build_rules(&HashSet::from([stock]), &exchange_info, endpoint());
        assert_eq!(dec!(5), rules[&stock].minimum_notional_size);
    }

    #[test]
    fn a_crypto_perpetual_with_a_coin_underlying_is_accepted() {
        let exchange_info = json!({
            "symbols": [{
                "symbol": "BTCUSDT",
                "status": "TRADING",
                "underlyingType": "COIN",
                "filters": filters(json!({"filterType": "MIN_NOTIONAL", "notional": "5"})),
            }],
        });
        let crypto = instrument(Currency::Btc, UnderlyingType::Perpetual);
        let rules = build_rules(&HashSet::from([crypto]), &exchange_info, endpoint());
        assert_eq!(dec!(5), rules[&crypto].minimum_notional_size);
    }

    #[test]
    #[should_panic(expected = "expected EQUITY, *_EQUITY or PREMARKET")]
    fn a_stock_perpetual_must_not_resolve_to_a_coin() {
        let exchange_info = json!({
            "symbols": [{
                "symbol": "ANTUSDT",
                "status": "TRADING",
                "underlyingType": "COIN",
                "filters": filters(json!({"filterType": "MIN_NOTIONAL", "notional": "5"})),
            }],
        });
        build_rules(
            &HashSet::from([instrument(Currency::Ant, UnderlyingType::Perpetual)]),
            &exchange_info,
            endpoint(),
        );
    }

    #[test]
    #[should_panic(expected = "expected COIN")]
    fn a_crypto_perpetual_must_not_resolve_to_an_equity() {
        let exchange_info = json!({
            "symbols": [{
                "symbol": "BTCUSDT",
                "status": "TRADING",
                "underlyingType": "EQUITY",
                "filters": filters(json!({"filterType": "MIN_NOTIONAL", "notional": "5"})),
            }],
        });
        build_rules(
            &HashSet::from([instrument(Currency::Btc, UnderlyingType::Perpetual)]),
            &exchange_info,
            endpoint(),
        );
    }

    #[test]
    #[should_panic(expected = "Binance did not return")]
    fn a_missing_symbol_panics() {
        let exchange_info = json!({"symbols": []});
        build_rules(
            &HashSet::from([instrument(Currency::Aapl, UnderlyingType::Spot)]),
            &exchange_info,
            endpoint(),
        );
    }

    #[test]
    fn halt_statuses_are_accepted() {
        for status in ["HALT", "BREAK", "TRADING_HALT"] {
            let exchange_info = json!({
                "symbols": [{
                    "symbol": "AAPLBUSDT",
                    "status": status,
                    "filters": filters(json!({"filterType": "NOTIONAL", "minNotional": "5"})),
                }],
            });
            let stock = instrument(Currency::Aapl, UnderlyingType::Spot);
            let rules = build_rules(&HashSet::from([stock]), &exchange_info, endpoint());
            assert_eq!("AAPLBUSDT", rules[&stock].exchange_symbol);
        }
    }

    #[test]
    #[should_panic(expected = "is not tradable")]
    fn a_non_trading_symbol_panics() {
        let exchange_info = json!({
            "symbols": [{
                "symbol": "AAPLBUSDT",
                "status": "PENDING_TRADING",
                "filters": filters(json!({"filterType": "NOTIONAL", "minNotional": "5"})),
            }],
        });
        build_rules(
            &HashSet::from([instrument(Currency::Aapl, UnderlyingType::Spot)]),
            &exchange_info,
            endpoint(),
        );
    }

    /// One field per line, indented by four spaces so a filter stays one line.
    #[test]
    fn symbol_objects_are_printed_with_four_space_indentation() {
        let symbol = json!({
            "symbol": "AAPLBUSDT",
            "status": "TRADING",
            "filters": [{"filterType": "PRICE_FILTER", "tickSize": "0.01"}],
        });
        assert_eq!(
            "{\n    \"filters\": [\n        {\n            \"filterType\": \"PRICE_FILTER\",\n            \"tickSize\": \"0.01\"\n        }\n    ],\n    \"status\": \"TRADING\",\n    \"symbol\": \"AAPLBUSDT\"\n}",
            to_pretty_json(&symbol)
        );
    }
}
