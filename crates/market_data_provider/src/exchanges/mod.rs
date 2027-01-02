mod binance;
mod okx;
mod router;
// Temporary development stand-in for venue feeds; the whole module will be deleted.
mod synthetic;
mod websocket;
mod worker;

use std::collections::{HashMap, HashSet};

use anyhow::{Context, Result};
use strum::IntoEnumIterator;
use tokio::runtime::Handle;

use crate::gnosis_client::GnosisClient;
use binance::BinanceConnector;
use binance::instrument_rules::fetch_instrument_rules as fetch_binance_instrument_rules;
use binance::kline::fetch_klines as fetch_binance_klines;
use leyline::bark::Notifier;
use leyline::rate_limit::{FixedWindow, RateLimiter};
use leyline::rest::{HostBudget, RestClient};
use leyline::types::{ConnectedApi, ConnectedApis};
use leyline::types::{
    Exchange, Instrument, InstrumentRules, Kline, MarketData, MarketDataType, Topic, UnderlyingType,
};
use okx::OkxConnector;
pub(crate) use router::ExchangeRouter;

/// Fetches the rules for `instruments` from their exchanges. OKX is still synthetic and has no
/// rules; its dummy arm keeps this dispatch exchange-agnostic until the real connector lands.
pub(crate) async fn fetch_instrument_rules<R: RateLimiter>(
    rest: &RestClient<R>,
    demo: bool,
    instruments: &HashSet<Instrument>,
) -> Result<InstrumentRules> {
    let instruments_by_exchange = instruments_by_exchange(instruments);
    let mut rules = InstrumentRules::new();
    for (exchange, instruments) in instruments_by_exchange {
        let fetched = match exchange {
            Exchange::Binance => fetch_binance_instrument_rules(rest, demo, &instruments).await,
            Exchange::Okx => Ok(InstrumentRules::new()),
        };
        rules.extend(fetched.with_context(|| format!("failed to fetch the {exchange} rules"))?);
    }
    Ok(rules)
}

/// Fetches the completed k lines of `instruments`, oldest first per instrument. Binance needs one
/// request per instrument (the venue's batch limit is the whole history this provider keeps); the
/// synthetic OKX feed builds the same shape locally.
pub(crate) async fn fetch_klines<R: RateLimiter>(
    rest: &RestClient<R>,
    demo: bool,
    instruments: &HashSet<Instrument>,
) -> HashMap<Instrument, Result<Vec<Kline>, String>> {
    let instruments_by_exchange = instruments_by_exchange(instruments);
    let mut klines = HashMap::new();
    for (exchange, instruments) in instruments_by_exchange {
        match exchange {
            Exchange::Binance => {
                klines.extend(fetch_binance_klines(rest, demo, &instruments).await);
            }
            Exchange::Okx => {
                klines.extend(
                    synthetic::history(&instruments)
                        .into_iter()
                        .map(|(instrument, history)| (instrument, Ok::<_, String>(history))),
                );
            }
        }
    }
    klines
}

/// The instruments of each exchange, so a per-venue fetch gets only its own.
fn instruments_by_exchange(
    instruments: &HashSet<Instrument>,
) -> HashMap<Exchange, HashSet<Instrument>> {
    let mut instruments_by_exchange: HashMap<Exchange, HashSet<Instrument>> = HashMap::new();
    for instrument in instruments {
        instruments_by_exchange
            .entry(instrument.exchange)
            .or_default()
            .insert(*instrument);
    }
    instruments_by_exchange
}

/// Instruments whose rules the request needs. A Binance spot index price is fed by the same
/// underlying's perpetual, so that perpetual must be validated too even when the strategy only
/// names the spot instrument.
pub(crate) fn rule_instruments(topics: &HashSet<Topic>) -> HashSet<Instrument> {
    let mut instruments = HashSet::new();
    for topic in topics {
        instruments.insert(topic.instrument);
        if topic.instrument.exchange == Exchange::Binance
            && topic.instrument.underlying_type == UnderlyingType::Spot
            && topic.market_data_type == MarketDataType::IndexPrice
        {
            instruments.insert(Instrument {
                underlying_type: UnderlyingType::Perpetual,
                ..topic.instrument
            });
        }
    }
    instruments
}

/// What every connector may need besides its venue; each worker gets its own clone.
#[derive(Clone)]
pub(crate) struct ConnectorContext {
    pub(crate) gnosis_client: GnosisClient,
    pub(crate) notifier: Notifier,
    pub(crate) rest_client: RestClient<FixedWindow>,
    /// The provider's background runtime; non-hot tasks spawned by the exchange workers run there
    /// so they never occupy a pinned worker's core.
    pub(crate) background_runtime: Handle,
}

/// Every exchange's REST budgets; the synthetic OKX feed calls no REST.
pub(crate) fn rest_budgets() -> Vec<HostBudget<FixedWindow>> {
    binance::host_budgets()
}

/// One venue connection, driven by its exchange's dedicated single-threaded runtime, so it need not be `Send`.
/// Each connector is built by its own `new`, which connects nothing; venue connections open in `subscribe`.
pub(crate) trait ExchangeConnector {
    const EXCHANGE: Exchange;
    /// Venue APIs this connector calls, served by `/connected_apis`. Hardcoded, so expect to edit it by hand
    /// whenever the connector starts or stops calling a venue API.
    const CONNECTED_APIS: &'static [ConnectedApi];

    async fn subscribe(&mut self, topics: &HashSet<Topic>) -> Result<()>;

    async fn unsubscribe(&mut self, topics: &HashSet<Topic>) -> Result<()>;

    /// Must be cancel-safe: the worker races it against subscription commands.
    async fn next_event(&mut self) -> MarketData;

    /// Returns an already-buffered event without awaiting I/O, letting the worker drain a full
    /// batch (such as every trade in one SBE frame) straight to shared memory before returning to
    /// `select!`.
    fn try_next_event(&mut self) -> Option<MarketData> {
        None
    }

    /// Called once before the worker stops, to close venue connections gracefully.
    async fn disconnect(&mut self);
}

/// The exhaustive match stops a new exchange from compiling until its APIs are listed.
pub(crate) fn connected_apis() -> ConnectedApis {
    Exchange::iter()
        .map(|exchange| {
            let apis = match exchange {
                Exchange::Binance => <BinanceConnector>::CONNECTED_APIS,
                Exchange::Okx => OkxConnector::CONNECTED_APIS,
            };
            (exchange, apis)
        })
        .collect()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::gnosis_client::tests::unreachable_gnosis_client;
    use leyline::rate_limit::SlidingWindow;
    use leyline::testing::test_instrument;
    use leyline::types::{Currency, MarketDataType, UnderlyingType};

    #[tokio::test]
    async fn okx_has_no_instrument_rules() {
        let instrument = test_instrument(
            Exchange::Okx,
            Currency::Btc,
            Currency::Usdt,
            UnderlyingType::Spot,
        );
        let context = test_connector_context();
        assert!(
            fetch_instrument_rules(&context.rest_client, false, &HashSet::from([instrument]))
                .await
                .expect("the OKX dummy never fails")
                .is_empty()
        );
    }

    #[tokio::test]
    async fn okx_fetches_work_with_any_rate_limiter() {
        let instrument = test_instrument(
            Exchange::Okx,
            Currency::Btc,
            Currency::Usdt,
            UnderlyingType::Spot,
        );
        let rest = RestClient::<SlidingWindow>::new(Vec::new());
        assert!(
            fetch_instrument_rules(&rest, false, &HashSet::from([instrument]))
                .await
                .expect("the OKX dummy never fails")
                .is_empty()
        );
        let histories = fetch_klines(&rest, false, &HashSet::from([instrument])).await;
        assert!(
            histories[&instrument]
                .as_ref()
                .expect("synthetic history succeeds")
                .len()
                > 1
        );
    }

    #[test]
    fn a_binance_spot_index_price_also_needs_its_perpetual_rule() {
        let spot = test_instrument(
            Exchange::Binance,
            Currency::Btc,
            Currency::Usdt,
            UnderlyingType::Spot,
        );
        let market_data_type = MarketDataType::IndexPrice;
        let instruments = rule_instruments(&HashSet::from([Topic {
            instrument: spot,
            market_data_type,
        }]));
        assert!(instruments.contains(&spot));
        assert!(instruments.contains(&Instrument {
            underlying_type: UnderlyingType::Perpetual,
            ..spot
        }));
        assert_eq!(2, instruments.len());
    }

    /// For connectors that never fetch a key or alert, such as OKX's.
    pub(crate) fn test_connector_context() -> ConnectorContext {
        ConnectorContext {
            gnosis_client: unreachable_gnosis_client(),
            notifier: Notifier::Log,
            rest_client: RestClient::new(Vec::new()),
            background_runtime: Handle::current(),
        }
    }
}
