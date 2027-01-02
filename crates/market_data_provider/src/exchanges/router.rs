use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};

use anyhow::Result;
use strum::IntoEnumIterator;

use super::binance::HttpDepthSnapshots;
use super::worker::{WorkerHandle, failed_reply, spawn_worker};
use super::{BinanceConnector, ConnectorContext, OkxConnector};
use crate::config::MAX_WORKERS_PER_EXCHANGE;
use crate::utils::RealClock;
use layline::affinity::CoreId;
use layline::types::{Exchange, MarketDataType, SpeedMode, StrategyName, Topic};
use layline::websocket::TungsteniteClient;

/// Zero-based worker shard index within one exchange (`0` = BBO, `1` = trades/order books,
/// `2` = prices/klines when sharded across three workers).
type WorkerShardIndex = usize;

/// Routes each topic to the worker shard of its exchange and market data type. A worker starts with
/// its first topic and stops with its last.
pub(crate) struct ExchangeRouter {
    root_directory: PathBuf,
    demo: bool,
    speed_mode: SpeedMode,
    context: ConnectorContext,
    /// Exchange -> ordered CPUs indexed by [`WorkerShardIndex`]; populated for every supported
    /// exchange in `high_speed` mode (duplicates already rejected at config parse time) and empty
    /// in `low_speed` mode.
    worker_cpus: BTreeMap<Exchange, Vec<CoreId>>,
    workers: HashMap<(Exchange, WorkerShardIndex), WorkerHandle>,
}

impl ExchangeRouter {
    /// `demo` selects the venues' demo-trading data and `speed_mode` determines whether workers
    /// run pinned and busy-polled or event-driven.
    pub(crate) fn new(
        root_directory: &Path,
        demo: bool,
        speed_mode: SpeedMode,
        context: ConnectorContext,
        worker_cpus: BTreeMap<Exchange, Vec<CoreId>>,
    ) -> Self {
        Self {
            root_directory: root_directory.to_owned(),
            demo,
            speed_mode,
            context,
            worker_cpus,
            workers: HashMap::new(),
        }
    }

    pub(crate) fn root_directory(&self) -> &Path {
        &self.root_directory
    }

    /// Moves the strategy from `held` to `target`, one exchange after another. Returns why each topic
    /// could not be added or released; topics missing from the map succeeded.
    pub(crate) async fn set_topics(
        &mut self,
        strategy_name: &StrategyName,
        held: &HashSet<Topic>,
        target: &HashSet<Topic>,
    ) -> HashMap<Topic, String> {
        let mut held_by_exchange = group_by_exchange(held);
        let mut target_by_exchange = group_by_exchange(target);
        let mut failures = HashMap::new();
        for exchange in Exchange::iter() {
            let held = held_by_exchange.remove(&exchange).unwrap_or_default();
            let target = target_by_exchange.remove(&exchange).unwrap_or_default();
            let shard_count = self.shard_count(exchange);
            let held_by_shard = group_by_shard(&held, shard_count);
            let target_by_shard = group_by_shard(&target, shard_count);
            for shard_index in 0..shard_count {
                let held_shard = &held_by_shard[shard_index];
                let target_shard = &target_by_shard[shard_index];
                let running = self
                    .workers
                    .get(&(exchange, shard_index))
                    .is_some_and(|worker| !worker.has_stopped());
                // A stopped worker took the strategy's rings with it, so a new one is sent the
                // whole target for its shard.
                if (running && held_shard == target_shard) || (!running && target_shard.is_empty())
                {
                    continue;
                }
                let worker = match self.ensure_worker(exchange, shard_index) {
                    Ok(worker) => worker,
                    Err(reason) => {
                        failures.extend(failed_reply(target_shard, &reason));
                        continue;
                    }
                };
                failures.extend(worker.set_topics(strategy_name, target_shard).await);
            }
        }
        failures
    }

    fn shard_count(&self, exchange: Exchange) -> usize {
        self.worker_cpus
            .get(&exchange)
            .map_or(1, |cpus| cpus.len().max(1))
    }

    /// Returns one exchange worker shard, starting it if it is not running.
    pub(crate) fn ensure_worker(
        &mut self,
        exchange: Exchange,
        shard_index: WorkerShardIndex,
    ) -> Result<&WorkerHandle, String> {
        let key = (exchange, shard_index);
        let running = self
            .workers
            .get(&key)
            .is_some_and(|worker| !worker.has_stopped());
        if !running {
            let pinned_cpu = self
                .worker_cpus
                .get(&exchange)
                .and_then(|cpus| cpus.get(shard_index))
                .copied();
            let worker_label = if self.shard_count(exchange) > 1 {
                format!("{exchange}-w{shard_index}")
            } else {
                format!("{exchange}-worker")
            };
            match spawn_exchange_worker(
                exchange,
                &self.root_directory,
                self.demo,
                self.speed_mode,
                &self.context,
                pinned_cpu,
                worker_label,
            ) {
                Ok(worker) => {
                    self.workers.insert(key, worker);
                }
                Err(error) => {
                    self.workers.remove(&key);
                    return Err(format!("failed to start {exchange} worker: {error:#}"));
                }
            }
        }
        Ok(&self.workers[&key])
    }
}

/// Moves a topic to the hot worker group that owns its market data type, so every ring has one
/// writer. With two or three workers the groups are:
///
/// - 2: BBO, then everything else.
/// - 3: BBO; trades and the order book; prices and k lines.
///
/// A single worker keeps all types.
fn group_by_shard(topics: &HashSet<Topic>, shard_count: usize) -> Vec<HashSet<Topic>> {
    let shard_count = shard_count.clamp(1, MAX_WORKERS_PER_EXCHANGE);
    let mut groups: Vec<HashSet<Topic>> = (0..shard_count).map(|_| HashSet::new()).collect();
    for topic in topics {
        let shard_index = worker_shard(topic.market_data_type, shard_count);
        groups[shard_index].insert(*topic);
    }
    groups
}

fn worker_shard(market_data_type: MarketDataType, shard_count: usize) -> WorkerShardIndex {
    match shard_count {
        2 => usize::from(market_data_type != MarketDataType::Bbo),
        3 => match market_data_type {
            MarketDataType::Bbo => 0,
            MarketDataType::Trade | MarketDataType::AggregateTrade | MarketDataType::OrderBook => 1,
            MarketDataType::MarkPrice | MarketDataType::IndexPrice | MarketDataType::Kline => 2,
        },
        _ => 0,
    }
}

/// The only per-exchange code in routing: add an arm here when adding an exchange.
fn spawn_exchange_worker(
    exchange: Exchange,
    root_directory: &Path,
    demo: bool,
    speed_mode: SpeedMode,
    context: &ConnectorContext,
    pinned_cpu: Option<CoreId>,
    worker_label: String,
) -> Result<WorkerHandle> {
    match exchange {
        Exchange::Binance => {
            let context = context.clone();
            spawn_worker(
                root_directory,
                demo,
                speed_mode,
                pinned_cpu,
                worker_label,
                move || {
                    let background_runtime = context.background_runtime.clone();
                    let ws_runtime = context.background_runtime;
                    BinanceConnector::new(
                        demo,
                        move |_| TungsteniteClient::with_background_runtime(ws_runtime.clone()),
                        context.gnosis_client,
                        context.notifier,
                        RealClock,
                        HttpDepthSnapshots::new(demo, context.rest_client),
                        background_runtime,
                    )
                },
            )
        }
        Exchange::Okx => spawn_worker(
            root_directory,
            demo,
            speed_mode,
            pinned_cpu,
            worker_label,
            OkxConnector::new,
        ),
    }
}

fn group_by_exchange(topics: &HashSet<Topic>) -> HashMap<Exchange, HashSet<Topic>> {
    let mut groups: HashMap<Exchange, HashSet<Topic>> = HashMap::new();
    for topic in topics {
        groups
            .entry(topic.instrument.exchange)
            .or_default()
            .insert(*topic);
    }
    groups
}

#[cfg(test)]
mod tests {

    use tempfile::tempdir;

    use super::*;
    use crate::exchanges::tests::test_connector_context;
    use crate::exchanges::worker::tests::{stopped_worker, wait_until_stopped};
    use layline::testing::{test_instrument, test_topic};
    use layline::types::{Currency, MarketDataType, UnderlyingType};

    const STRATEGY_NAME: &str = "test_strategy";

    fn topic(exchange: Exchange, market_data_type: MarketDataType) -> Topic {
        test_topic(
            test_instrument(
                exchange,
                Currency::Btc,
                Currency::Usdt,
                UnderlyingType::Spot,
            ),
            market_data_type,
        )
    }

    fn running_exchanges(router: &ExchangeRouter) -> HashSet<Exchange> {
        router
            .workers
            .iter()
            .filter(|(_, worker)| !worker.has_stopped())
            .map(|((exchange, _), _)| *exchange)
            .collect()
    }

    async fn wait_until_idle(router: &ExchangeRouter) {
        for worker in router.workers.values() {
            wait_until_stopped(worker).await;
        }
    }

    #[test]
    fn topics_group_by_exchange() {
        let topics = HashSet::from([
            topic(Exchange::Okx, MarketDataType::Bbo),
            topic(Exchange::Binance, MarketDataType::Bbo),
            topic(Exchange::Okx, MarketDataType::Trade),
        ]);
        assert_eq!(
            HashMap::from([
                (
                    Exchange::Okx,
                    HashSet::from([
                        topic(Exchange::Okx, MarketDataType::Bbo),
                        topic(Exchange::Okx, MarketDataType::Trade),
                    ])
                ),
                (
                    Exchange::Binance,
                    HashSet::from([topic(Exchange::Binance, MarketDataType::Bbo)])
                ),
            ]),
            group_by_exchange(&topics)
        );
    }

    #[test]
    fn market_data_types_partition_into_worker_shards() {
        assert_eq!(0, worker_shard(MarketDataType::Bbo, 2));
        assert_eq!(1, worker_shard(MarketDataType::Trade, 2));
        assert_eq!(1, worker_shard(MarketDataType::OrderBook, 2));
        assert_eq!(1, worker_shard(MarketDataType::MarkPrice, 2));
        assert_eq!(1, worker_shard(MarketDataType::Kline, 2));

        assert_eq!(0, worker_shard(MarketDataType::Bbo, 3));
        assert_eq!(1, worker_shard(MarketDataType::Trade, 3));
        assert_eq!(1, worker_shard(MarketDataType::AggregateTrade, 3));
        assert_eq!(1, worker_shard(MarketDataType::OrderBook, 3));
        assert_eq!(2, worker_shard(MarketDataType::MarkPrice, 3));
        assert_eq!(2, worker_shard(MarketDataType::IndexPrice, 3));
        assert_eq!(2, worker_shard(MarketDataType::Kline, 3));

        let topics = HashSet::from([
            topic(Exchange::Binance, MarketDataType::Bbo),
            topic(Exchange::Binance, MarketDataType::Trade),
            topic(Exchange::Binance, MarketDataType::MarkPrice),
        ]);
        let groups = group_by_shard(&topics, 3);
        assert_eq!(1, groups[0].len());
        assert_eq!(1, groups[1].len());
        assert_eq!(1, groups[2].len());
        assert!(groups.iter().flatten().all(|topic| topics.contains(topic)));
    }

    /// OKX only: starting Binance's worker would reach the venue.
    #[tokio::test]
    async fn router_answers_every_topic() {
        let strategy_name = StrategyName::from(STRATEGY_NAME);
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let mut router = ExchangeRouter::new(
            directory.path(),
            false,
            SpeedMode::LowSpeed,
            test_connector_context(),
            BTreeMap::new(),
        );
        let topics = HashSet::from([
            topic(Exchange::Okx, MarketDataType::Bbo),
            topic(Exchange::Okx, MarketDataType::Trade),
        ]);

        let failures = router
            .set_topics(&strategy_name, &HashSet::new(), &topics)
            .await;
        assert!(failures.is_empty(), "{failures:?}");
        assert!(
            topics
                .iter()
                .all(|topic| { topic.ring_key().file_path(directory.path()).exists() })
        );
        assert!(
            router
                .set_topics(&strategy_name, &topics, &HashSet::new())
                .await
                .is_empty()
        );
    }

    #[tokio::test]
    async fn workers_start_on_demand_and_stop_when_idle() {
        let strategy_name = StrategyName::from(STRATEGY_NAME);
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let mut router = ExchangeRouter::new(
            directory.path(),
            false,
            SpeedMode::LowSpeed,
            test_connector_context(),
            BTreeMap::new(),
        );
        assert!(running_exchanges(&router).is_empty());

        let okx_bbo = HashSet::from([topic(Exchange::Okx, MarketDataType::Bbo)]);
        let okx_trade = HashSet::from([topic(Exchange::Okx, MarketDataType::Trade)]);
        let okx_topics: HashSet<Topic> = okx_bbo.union(&okx_trade).copied().collect();
        assert!(
            router
                .set_topics(&strategy_name, &HashSet::new(), &okx_topics)
                .await
                .is_empty()
        );
        assert_eq!(HashSet::from([Exchange::Okx]), running_exchanges(&router));

        assert!(
            router
                .set_topics(&strategy_name, &okx_topics, &okx_trade)
                .await
                .is_empty()
        );
        assert_eq!(HashSet::from([Exchange::Okx]), running_exchanges(&router));
        assert!(
            router
                .set_topics(&strategy_name, &okx_trade, &HashSet::new())
                .await
                .is_empty()
        );
        wait_until_idle(&router).await;

        // Releasing from a stopped worker neither fails nor starts a new one.
        assert!(
            router
                .set_topics(&strategy_name, &okx_bbo, &HashSet::new())
                .await
                .is_empty()
        );
        assert!(running_exchanges(&router).is_empty());
    }

    #[tokio::test]
    async fn stopped_worker_is_replaced_and_sent_the_held_topics() {
        let strategy_name = StrategyName::from(STRATEGY_NAME);
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let mut router = ExchangeRouter::new(
            directory.path(),
            false,
            SpeedMode::LowSpeed,
            test_connector_context(),
            BTreeMap::new(),
        );
        router
            .workers
            .insert((Exchange::Okx, 0), stopped_worker(Exchange::Okx));

        // The strategy already held the topic, so only the stopped worker makes the router send it.
        let okx_trade = HashSet::from([topic(Exchange::Okx, MarketDataType::Trade)]);
        assert!(
            router
                .set_topics(&strategy_name, &okx_trade, &okx_trade)
                .await
                .is_empty()
        );
        assert!(
            router
                .workers
                .get(&(Exchange::Okx, 0))
                .is_some_and(|worker| !worker.has_stopped())
        );
    }
}
