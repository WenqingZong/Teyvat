use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::thread;
use std::time::Duration;

use anyhow::Result;
use tokio::runtime::Builder as RuntimeBuilder;
use tokio::select;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::sync::oneshot;
use tokio::time::timeout;
use tracing::{info, warn};

use super::ExchangeConnector;
use layline::shared_memory::{MarketDataWriter, SerializedMarketData};
use layline::types::{Exchange, Kline, MarketData, MarketDataType, RingKey, StrategyName, Topic};

/// A command to one exchange worker.
enum WorkerCommand {
    /// Makes `topics` the strategy's whole set on this exchange.
    SetTopics(SetTopics),
    /// Resets the strategy's k line rings and writes the history `/subscribe` fetched, before the
    /// subscription itself is installed.
    BackfillKlines(BackfillKlines),
}

struct SetTopics {
    strategy_name: StrategyName,
    topics: HashSet<Topic>,
    reply_sender: oneshot::Sender<WorkerReply>,
}

struct BackfillKlines {
    strategy_name: StrategyName,
    klines_by_topic: HashMap<Topic, Vec<Kline>>,
    reply_sender: oneshot::Sender<WorkerReply>,
}

/// Why each topic could not be added or released; topics missing from the map succeeded.
pub(super) type WorkerReply = HashMap<Topic, String>;

pub(super) fn failed_reply(topics: &HashSet<Topic>, reason: &str) -> WorkerReply {
    topics
        .iter()
        .map(|topic| (*topic, reason.to_owned()))
        .collect()
}

const WORKER_REPLY_TIMEOUT: Duration = Duration::from_secs(15);

/// Thread-safe entry point to one exchange worker; dropping it stops the worker.
pub(crate) struct WorkerHandle {
    exchange: Exchange,
    commands: UnboundedSender<WorkerCommand>,
}

impl WorkerHandle {
    /// Makes `topics` the strategy's whole set on this exchange, so sending the same set twice changes nothing.
    pub(super) async fn set_topics(
        &self,
        strategy_name: &StrategyName,
        topics: &HashSet<Topic>,
    ) -> WorkerReply {
        let (reply_sender, reply_receiver) = oneshot::channel();
        let command = WorkerCommand::SetTopics(SetTopics {
            strategy_name: strategy_name.clone(),
            topics: topics.clone(),
            reply_sender,
        });
        self.send(command, topics.clone(), reply_receiver).await
    }

    /// Resets the strategy's k line rings and writes the fetched history, before the subscription is installed.
    pub(crate) async fn backfill_klines(
        &self,
        strategy_name: &StrategyName,
        klines_by_topic: &HashMap<Topic, Vec<Kline>>,
    ) -> WorkerReply {
        let (reply_sender, reply_receiver) = oneshot::channel();
        let topics: HashSet<Topic> = klines_by_topic.keys().copied().collect();
        let command = WorkerCommand::BackfillKlines(BackfillKlines {
            strategy_name: strategy_name.clone(),
            klines_by_topic: klines_by_topic.clone(),
            reply_sender,
        });
        self.send(command, topics, reply_receiver).await
    }

    async fn send(
        &self,
        command: WorkerCommand,
        failure_topics: HashSet<Topic>,
        reply_receiver: oneshot::Receiver<WorkerReply>,
    ) -> WorkerReply {
        let exchange = self.exchange;
        if self.commands.send(command).is_err() {
            return failed_reply(&failure_topics, &format!("{exchange} worker has stopped"));
        }
        match timeout(WORKER_REPLY_TIMEOUT, reply_receiver).await {
            Ok(Ok(worker_reply)) => worker_reply,
            Ok(Err(_)) => failed_reply(&failure_topics, &format!("{exchange} worker has stopped")),
            Err(_) => failed_reply(
                &failure_topics,
                &format!("{exchange} worker did not answer within {WORKER_REPLY_TIMEOUT:?}"),
            ),
        }
    }

    pub(super) fn has_stopped(&self) -> bool {
        self.commands.is_closed()
    }
}

/// bcast writers are `!Send`, so each exchange gets its own thread that owns its connector and every strategy's rings.
/// The connector need not be `Send` either, so `new_connector` builds it on that thread.
pub(super) fn spawn_worker<Connector: ExchangeConnector>(
    root_directory: &Path,
    demo: bool,
    new_connector: impl FnOnce() -> Connector + Send + 'static,
) -> Result<WorkerHandle> {
    let runtime = RuntimeBuilder::new_current_thread().enable_all().build()?;
    let (commands, receiver) = unbounded_channel();
    let root_directory = root_directory.to_owned();
    thread::Builder::new()
        .name(format!("{}-worker", Connector::EXCHANGE))
        .spawn(move || {
            runtime.block_on(run_worker(root_directory, new_connector, receiver));
            info!("{} worker stopped", Connector::EXCHANGE);
        })?;
    let exchange = Connector::EXCHANGE;
    info!("{exchange} worker started, demo: {demo}");
    Ok(WorkerHandle {
        exchange: Connector::EXCHANGE,
        commands,
    })
}

async fn run_worker<Connector: ExchangeConnector>(
    root_directory: PathBuf,
    new_connector: impl FnOnce() -> Connector,
    commands: UnboundedReceiver<WorkerCommand>,
) {
    let worker = ExchangeWorker {
        connector: new_connector(),
        root_directory,
        strategies: HashMap::new(),
    };
    worker.run(commands).await;
}

struct ExchangeWorker<Connector> {
    connector: Connector,
    root_directory: PathBuf,
    /// Every strategy this worker publishes to; a strategy leaves with its last topic.
    strategies: HashMap<StrategyName, StrategyRings>,
}

/// One strategy's topics on this exchange and the rings they are written into.
#[derive(Default)]
struct StrategyRings {
    topics: HashSet<Topic>,
    writers: HashMap<RingKey, MarketDataWriter>,
}

/// Writes every bar of `entries` into `writer`, which already points at the ring.
fn write_klines(writer: &MarketDataWriter, entries: &[(Topic, &Vec<Kline>)]) {
    for (_, klines) in entries {
        for kline in *klines {
            writer.publish(&SerializedMarketData::new(&MarketData::Kline(*kline)));
        }
    }
}

impl<Connector: ExchangeConnector> ExchangeWorker<Connector> {
    async fn run(mut self, mut commands: UnboundedReceiver<WorkerCommand>) {
        loop {
            select! {
                command_option = commands.recv() => {
                    let Some(command) = command_option else {
                        break;
                    };
                    let (reply_sender, failures) = match command {
                        WorkerCommand::SetTopics(SetTopics { strategy_name, topics, reply_sender }) => {
                            let failures = self.set_topics(&strategy_name, &topics).await;
                            (reply_sender, failures)
                        }
                        WorkerCommand::BackfillKlines(BackfillKlines { strategy_name, klines_by_topic, reply_sender }) => {
                            let failures = self.backfill_klines(&strategy_name, &klines_by_topic);
                            (reply_sender, failures)
                        }
                    };
                    if reply_sender.send(failures).is_err() {
                        warn!("{} requester went away before the reply", Connector::EXCHANGE);
                    }
                }
                data = self.connector.next_event() => self.publish(&data),
            }
            if self.strategies.is_empty() {
                break;
            }
        }
        self.connector.disconnect().await;
    }

    /// Resets each k line ring once, then writes every backfilled bar into it. A strategy that
    /// already holds the topic reuses its writer; a new one writes through a temporary writer, and
    /// `set_topics` then joins the ring after it. Resetting per topic would erase the history written
    /// for the topics before it, because one ring holds every instrument of the same underlying type.
    fn backfill_klines(
        &mut self,
        strategy_name: &StrategyName,
        klines_by_topic: &HashMap<Topic, Vec<Kline>>,
    ) -> WorkerReply {
        let mut failures = WorkerReply::new();
        let mut klines_by_ring: HashMap<RingKey, Vec<(Topic, &Vec<Kline>)>> = HashMap::new();
        for (topic, klines) in klines_by_topic {
            debug_assert_eq!(topic.market_data_type, MarketDataType::Kline);
            klines_by_ring
                .entry(topic.ring_key())
                .or_default()
                .push((*topic, klines));
        }
        for (ring_key, entries) in klines_by_ring {
            let rings = self.strategies.entry(strategy_name.clone()).or_default();
            if let Entry::Vacant(entry) = rings.writers.entry(ring_key) {
                match MarketDataWriter::open(&self.root_directory, strategy_name, ring_key) {
                    Ok(writer) => {
                        entry.insert(writer);
                    }
                    Err(error) => {
                        let reason = format!("{error:#}");
                        for (topic, _) in entries {
                            failures.insert(topic, reason.clone());
                        }
                        continue;
                    }
                }
            }
            let writer = rings
                .writers
                .get_mut(&ring_key)
                .expect("the writer was opened above");
            writer.reset();
            write_klines(writer, &entries);
        }
        // A backfill always precedes its subscription on the same command channel. If every ring
        // failed, leave no empty strategy behind so the worker can stop as usual.
        if self
            .strategies
            .get(strategy_name)
            .is_some_and(|rings| rings.topics.is_empty() && rings.writers.is_empty())
        {
            self.strategies.remove(strategy_name);
        }
        failures
    }

    /// Opens the rings of the added topics, then has the exchange send the topics no strategy wanted
    /// before and stop the ones no strategy wants any more.
    async fn set_topics(
        &mut self,
        strategy_name: &StrategyName,
        topics: &HashSet<Topic>,
    ) -> WorkerReply {
        let mut failures = WorkerReply::new();
        let rings = self.strategies.entry(strategy_name.clone()).or_default();
        let dropped: Vec<Topic> = rings.topics.difference(topics).copied().collect();
        let mut opened = HashSet::new();
        for topic in topics.difference(&rings.topics) {
            // The router groups topics by exchange, so a topic of another exchange is a bug; the
            // panic stops the whole provider.
            let exchange = Connector::EXCHANGE;
            assert_eq!(
                exchange, topic.instrument.exchange,
                "{exchange} worker was sent {topic}"
            );
            if let Entry::Vacant(entry) = rings.writers.entry(topic.ring_key()) {
                match MarketDataWriter::open(&self.root_directory, strategy_name, topic.ring_key())
                {
                    Ok(writer) => {
                        entry.insert(writer);
                    }
                    Err(error) => {
                        failures.insert(*topic, format!("{error:#}"));
                        continue;
                    }
                }
            }
            opened.insert(*topic);
        }

        let newly_wanted: HashSet<Topic> = opened
            .iter()
            .filter(|topic| !self.is_wanted(topic))
            .copied()
            .collect();
        if !newly_wanted.is_empty()
            && let Err(error) = self.connector.subscribe(&newly_wanted).await
        {
            failures.extend(failed_reply(&newly_wanted, &format!("{error:#}")));
        }
        let rings = self
            .strategies
            .get_mut(strategy_name)
            .expect("the strategy was registered above");
        for topic in opened.iter().filter(|topic| !failures.contains_key(topic)) {
            let path = topic
                .ring_key()
                .file_path(&self.root_directory, strategy_name);
            let path = path.display();
            info!("publishing {topic} to {path}");
            rings.topics.insert(*topic);
        }
        for topic in &dropped {
            rings.topics.remove(topic);
        }
        let used: HashSet<RingKey> = rings.topics.iter().map(Topic::ring_key).collect();
        rings.writers.retain(|ring_key, _| used.contains(ring_key));
        if rings.topics.is_empty() {
            self.strategies.remove(strategy_name);
        }

        let unwanted: HashSet<Topic> = dropped
            .into_iter()
            .filter(|topic| !self.is_wanted(topic))
            .collect();
        if unwanted.is_empty() {
            return failures;
        }
        match self.connector.unsubscribe(&unwanted).await {
            Ok(()) => {
                for topic in &unwanted {
                    info!("stopped publishing {topic}, no strategy wants it");
                }
            }
            Err(error) => failures.extend(failed_reply(&unwanted, &format!("{error:#}"))),
        }
        failures
    }

    /// Whether any strategy reads `topic`, so the exchange must keep sending it.
    fn is_wanted(&self, topic: &Topic) -> bool {
        self.strategies
            .values()
            .any(|rings| rings.topics.contains(topic))
    }

    /// Serializes once, then writes the same bytes into the ring of every strategy that reads the topic.
    fn publish(&self, data: &MarketData) {
        let serialized = SerializedMarketData::new(data);
        let topic = serialized.topic();
        for rings in self
            .strategies
            .values()
            .filter(|rings| rings.topics.contains(&topic))
        {
            rings.writers[&topic.ring_key()].publish(&serialized);
        }
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::fs::create_dir_all;
    use std::future::pending;
    use std::num::NonZeroU64;

    use anyhow::bail;
    use tempfile::tempdir;
    use tokio::time::sleep;

    use super::*;
    use crate::exchanges::OkxConnector;
    use layline::shared_memory::MarketDataReader;
    use layline::testing::{test_instrument, test_kline, test_subscription, test_topic};
    use layline::types::ConnectedApi;
    use layline::types::{Currency, Instrument, MarketDataType, UnderlyingType};

    const FIRST_STRATEGY_NAME: &str = "first";
    const SECOND_STRATEGY_NAME: &str = "second";
    const STOP_TIMEOUT: Duration = Duration::from_secs(5);
    const DATA_TIMEOUT: Duration = Duration::from_secs(5);
    const POLL_INTERVAL: Duration = Duration::from_millis(1);
    /// Two synthetic ticks, so every topic a ring carries shows up at least once.
    const SAMPLED_MESSAGE_COUNT: usize = 4;

    /// Resolves once the worker thread has dropped its command receiver.
    pub(in crate::exchanges) async fn wait_until_stopped(worker: &WorkerHandle) {
        timeout(STOP_TIMEOUT, worker.commands.closed())
            .await
            .expect("worker is expected to stop");
    }

    /// A handle whose worker has already stopped.
    pub(in crate::exchanges) fn stopped_worker(exchange: Exchange) -> WorkerHandle {
        let (commands, receiver) = unbounded_channel();
        drop(receiver);
        WorkerHandle { exchange, commands }
    }

    /// Always rejects unsubscribing; accepts subscribing only if `ACCEPTS_SUBSCRIBE`.
    struct ScriptedConnector<const ACCEPTS_SUBSCRIBE: bool>;

    impl<const ACCEPTS_SUBSCRIBE: bool> ExchangeConnector for ScriptedConnector<ACCEPTS_SUBSCRIBE> {
        const EXCHANGE: Exchange = Exchange::Okx;
        const CONNECTED_APIS: &'static [ConnectedApi] = &[];

        async fn subscribe(&mut self, _topics: &HashSet<Topic>) -> Result<()> {
            if ACCEPTS_SUBSCRIBE {
                return Ok(());
            }
            bail!("venue is down")
        }

        async fn unsubscribe(&mut self, _topics: &HashSet<Topic>) -> Result<()> {
            bail!("venue is down")
        }

        async fn next_event(&mut self) -> MarketData {
            pending().await
        }

        async fn disconnect(&mut self) {}
    }

    fn bitcoin_topic(market_data_type: MarketDataType) -> Topic {
        okx_spot_topic(Currency::Btc, market_data_type)
    }

    fn ether_topic(market_data_type: MarketDataType) -> Topic {
        okx_spot_topic(Currency::Eth, market_data_type)
    }

    fn okx_spot_topic(base: Currency, market_data_type: MarketDataType) -> Topic {
        test_topic(
            test_instrument(Exchange::Okx, base, Currency::Usdt, UnderlyingType::Spot),
            market_data_type,
        )
    }

    fn spawn<Connector: ExchangeConnector>(
        root_directory: &Path,
        new_connector: impl FnOnce() -> Connector + Send + 'static,
    ) -> WorkerHandle {
        spawn_worker(root_directory, false, new_connector)
            .expect("spawning a worker is expected to not fail")
    }

    /// The distinct topics among the next messages of the strategy's ring that carries `topic`.
    async fn next_topics(
        root_directory: &Path,
        strategy_name: &StrategyName,
        topic: Topic,
    ) -> HashSet<Topic> {
        let reader =
            MarketDataReader::open(&[test_subscription(root_directory, strategy_name, topic)])
                .expect("reader open is expected to not fail");
        let mut topics = Vec::new();
        timeout(DATA_TIMEOUT, async {
            while topics.len() < SAMPLED_MESSAGE_COUNT {
                reader
                    .poll(|data, _received_at_nanoseconds| topics.push(data.topic()))
                    .expect("poll is expected to not fail");
                sleep(POLL_INTERVAL).await;
            }
        })
        .await
        .expect("market data is expected to keep arriving");
        topics.into_iter().collect()
    }

    #[tokio::test]
    async fn worker_sets_topics_and_repeating_a_set_changes_nothing() {
        let first_strategy_name = StrategyName::from(FIRST_STRATEGY_NAME);
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let worker = spawn(directory.path(), OkxConnector::new);
        let bbo = HashSet::from([bitcoin_topic(MarketDataType::Bbo)]);
        let topics = HashSet::from([
            bitcoin_topic(MarketDataType::Bbo),
            bitcoin_topic(MarketDataType::Trade),
        ]);

        let reply = worker.set_topics(&first_strategy_name, &topics).await;
        assert!(reply.is_empty(), "{reply:?}");
        assert!(topics.iter().all(|topic| {
            topic
                .ring_key()
                .file_path(directory.path(), &first_strategy_name)
                .exists()
        }));
        assert!(
            worker
                .set_topics(&first_strategy_name, &topics)
                .await
                .is_empty()
        );
        assert!(
            worker
                .set_topics(&first_strategy_name, &bbo)
                .await
                .is_empty()
        );
        assert!(
            worker
                .set_topics(&first_strategy_name, &HashSet::new())
                .await
                .is_empty()
        );
    }

    #[tokio::test]
    async fn each_strategy_receives_only_its_own_topics() {
        let first_strategy_name = StrategyName::from(FIRST_STRATEGY_NAME);
        let second_strategy_name = StrategyName::from(SECOND_STRATEGY_NAME);
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let worker = spawn(directory.path(), OkxConnector::new);
        let bitcoin = bitcoin_topic(MarketDataType::Bbo);
        let ether = ether_topic(MarketDataType::Bbo);
        assert!(
            worker
                .set_topics(&first_strategy_name, &HashSet::from([bitcoin, ether]))
                .await
                .is_empty()
        );
        assert!(
            worker
                .set_topics(&second_strategy_name, &HashSet::from([bitcoin]))
                .await
                .is_empty()
        );

        assert_eq!(
            HashSet::from([bitcoin, ether]),
            next_topics(directory.path(), &first_strategy_name, bitcoin).await
        );
        assert_eq!(
            HashSet::from([bitcoin]),
            next_topics(directory.path(), &second_strategy_name, bitcoin).await
        );

        assert!(
            worker
                .set_topics(&first_strategy_name, &HashSet::from([ether]))
                .await
                .is_empty()
        );
        assert_eq!(
            HashSet::from([bitcoin]),
            next_topics(directory.path(), &second_strategy_name, bitcoin).await
        );
    }

    #[tokio::test]
    async fn exchange_stops_sending_a_topic_only_after_its_last_strategy() {
        let first_strategy_name = StrategyName::from(FIRST_STRATEGY_NAME);
        let second_strategy_name = StrategyName::from(SECOND_STRATEGY_NAME);
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let bbo = HashSet::from([bitcoin_topic(MarketDataType::Bbo)]);
        let worker = spawn(directory.path(), || ScriptedConnector::<true>);
        assert!(
            worker
                .set_topics(&first_strategy_name, &bbo)
                .await
                .is_empty()
        );
        assert!(
            worker
                .set_topics(&second_strategy_name, &bbo)
                .await
                .is_empty()
        );

        // The connector rejects every unsubscription, so a reply without failures means it was never asked.
        assert!(
            worker
                .set_topics(&first_strategy_name, &HashSet::new())
                .await
                .is_empty()
        );
        assert_eq!(
            bbo.len(),
            worker
                .set_topics(&second_strategy_name, &HashSet::new())
                .await
                .len()
        );
    }

    /// Collects the next `count` Kline open times from a strategy's Kline ring.
    async fn next_kline_open_times(
        root_directory: &Path,
        strategy_name: &StrategyName,
        count: usize,
    ) -> Vec<u64> {
        let topic = okx_spot_topic(Currency::Btc, MarketDataType::Kline);
        let reader =
            MarketDataReader::open(&[test_subscription(root_directory, strategy_name, topic)])
                .expect("reader open is expected to not fail");
        let mut open_times = Vec::new();
        timeout(DATA_TIMEOUT, async {
            while open_times.len() < count {
                reader
                    .poll(|data, _received_at_nanoseconds| {
                        if let MarketData::Kline(kline) = data {
                            open_times.push(kline.open_time_nanoseconds.get());
                        }
                    })
                    .expect("poll is expected to not fail");
                sleep(POLL_INTERVAL).await;
            }
        })
        .await
        .expect("klines are expected to keep arriving");
        open_times
    }

    #[tokio::test]
    async fn kline_history_is_written_before_the_live_feed() {
        let strategy_name = StrategyName::from(FIRST_STRATEGY_NAME);
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let worker = spawn(directory.path(), OkxConnector::new);
        let topic = okx_spot_topic(Currency::Btc, MarketDataType::Kline);
        let history = HashMap::from([(
            topic,
            vec![
                test_kline(topic.instrument, NonZeroU64::new(1_000).expect("not zero")),
                test_kline(topic.instrument, NonZeroU64::new(2_000).expect("not zero")),
            ],
        )]);

        assert!(
            worker
                .backfill_klines(&strategy_name, &history)
                .await
                .is_empty()
        );
        let reply = worker
            .set_topics(&strategy_name, &HashSet::from([topic]))
            .await;
        assert!(reply.is_empty(), "{reply:?}");
        let open_times = next_kline_open_times(directory.path(), &strategy_name, 3).await;
        assert_eq!(vec![1_000, 2_000], open_times[..2]);
        assert!(open_times[2] > 2_000);
    }

    #[tokio::test]
    async fn histories_of_instruments_sharing_a_kline_ring_all_survive_the_reset() {
        let strategy_name = StrategyName::from(FIRST_STRATEGY_NAME);
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let worker = spawn(directory.path(), OkxConnector::new);
        let bitcoin_topic = okx_spot_topic(Currency::Btc, MarketDataType::Kline);
        let ether_topic = okx_spot_topic(Currency::Eth, MarketDataType::Kline);
        assert_eq!(bitcoin_topic.ring_key(), ether_topic.ring_key());
        let history = HashMap::from([
            (
                bitcoin_topic,
                vec![test_kline(
                    bitcoin_topic.instrument,
                    NonZeroU64::new(1_000).expect("not zero"),
                )],
            ),
            (
                ether_topic,
                vec![test_kline(
                    ether_topic.instrument,
                    NonZeroU64::new(2_000).expect("not zero"),
                )],
            ),
        ]);

        assert!(
            worker
                .backfill_klines(&strategy_name, &history)
                .await
                .is_empty()
        );
        assert!(
            worker
                .set_topics(&strategy_name, &HashSet::from([bitcoin_topic, ether_topic]))
                .await
                .is_empty()
        );
        let open_times = next_kline_open_times(directory.path(), &strategy_name, 2).await;
        assert!(open_times.contains(&1_000), "{open_times:?}");
        assert!(open_times.contains(&2_000), "{open_times:?}");
    }

    /// A strategy that still holds the topic when `/subscribe` repeats it (a restart inside the
    /// lease) must get the ring reset and the history rewritten, not a second live subscription.
    #[tokio::test]
    async fn backfilling_an_already_held_kline_ring_resets_and_refills_it() {
        let strategy_name = StrategyName::from(FIRST_STRATEGY_NAME);
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let worker = spawn(directory.path(), OkxConnector::new);
        let topic = okx_spot_topic(Currency::Btc, MarketDataType::Kline);
        assert!(
            worker
                .set_topics(&strategy_name, &HashSet::from([topic]))
                .await
                .is_empty()
        );

        let history = HashMap::from([(
            topic,
            vec![test_kline(
                topic.instrument,
                NonZeroU64::new(1_000).expect("not zero"),
            )],
        )]);
        assert!(
            worker
                .backfill_klines(&strategy_name, &history)
                .await
                .is_empty()
        );
        let open_times = next_kline_open_times(directory.path(), &strategy_name, 1).await;
        assert_eq!(1_000, open_times[0]);
        // The live topic is still held, so subsequent messages are the synthetic feed, not a second
        // subscription or a replay.
        assert!(
            worker
                .set_topics(&strategy_name, &HashSet::from([topic]))
                .await
                .is_empty()
        );
    }

    #[tokio::test]
    async fn kline_history_reaches_only_the_subscribing_strategy() {
        let first_strategy_name = StrategyName::from(FIRST_STRATEGY_NAME);
        let second_strategy_name = StrategyName::from(SECOND_STRATEGY_NAME);
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let worker = spawn(directory.path(), OkxConnector::new);
        let topic = okx_spot_topic(Currency::Btc, MarketDataType::Kline);
        assert!(
            worker
                .set_topics(&first_strategy_name, &HashSet::from([topic]))
                .await
                .is_empty()
        );

        let history = HashMap::from([(
            topic,
            vec![test_kline(
                topic.instrument,
                NonZeroU64::new(1_000).expect("not zero"),
            )],
        )]);
        assert!(
            worker
                .backfill_klines(&second_strategy_name, &history)
                .await
                .is_empty()
        );
        assert!(
            worker
                .set_topics(&second_strategy_name, &HashSet::from([topic]))
                .await
                .is_empty()
        );
        let second_open_times =
            next_kline_open_times(directory.path(), &second_strategy_name, 1).await;
        assert_eq!(1_000, second_open_times[0]);
        let first_open_times =
            next_kline_open_times(directory.path(), &first_strategy_name, 1).await;
        assert!(first_open_times[0] > 2_000);
    }

    #[tokio::test]
    async fn worker_stops_after_its_last_strategy() {
        let first_strategy_name = StrategyName::from(FIRST_STRATEGY_NAME);
        let second_strategy_name = StrategyName::from(SECOND_STRATEGY_NAME);
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let worker = spawn(directory.path(), OkxConnector::new);
        let bbo = HashSet::from([bitcoin_topic(MarketDataType::Bbo)]);
        for strategy_name in [&first_strategy_name, &second_strategy_name] {
            assert!(worker.set_topics(strategy_name, &bbo).await.is_empty());
        }
        assert!(
            worker
                .set_topics(&first_strategy_name, &HashSet::new())
                .await
                .is_empty()
        );
        assert!(!worker.has_stopped());
        assert!(
            worker
                .set_topics(&second_strategy_name, &HashSet::new())
                .await
                .is_empty()
        );

        wait_until_stopped(&worker).await;
    }

    #[tokio::test]
    #[should_panic(expected = "OKX worker was sent Binance/")]
    async fn topic_of_another_exchange_panics() {
        let first_strategy_name = StrategyName::from(FIRST_STRATEGY_NAME);
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let mut worker = ExchangeWorker {
            connector: OkxConnector::new(),
            root_directory: directory.path().to_owned(),
            strategies: HashMap::new(),
        };
        let binance_topic = Topic {
            instrument: Instrument {
                exchange: Exchange::Binance,
                ..bitcoin_topic(MarketDataType::Bbo).instrument
            },
            market_data_type: MarketDataType::Bbo,
        };
        worker
            .set_topics(&first_strategy_name, &HashSet::from([binance_topic]))
            .await;
    }

    #[tokio::test]
    async fn ring_open_failure_is_reported() {
        let first_strategy_name = StrategyName::from(FIRST_STRATEGY_NAME);
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let bbo = bitcoin_topic(MarketDataType::Bbo);
        create_dir_all(
            bbo.ring_key()
                .file_path(directory.path(), &first_strategy_name),
        )
        .expect("creating the ring path as a directory is expected to not fail");
        let worker = spawn(directory.path(), OkxConnector::new);
        let reply = worker
            .set_topics(&first_strategy_name, &HashSet::from([bbo]))
            .await;
        assert!(reply.contains_key(&bbo));
    }

    #[tokio::test]
    async fn exchange_failures_fail_only_affected_topics() {
        let first_strategy_name = StrategyName::from(FIRST_STRATEGY_NAME);
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let bbo = bitcoin_topic(MarketDataType::Bbo);
        let trade = bitcoin_topic(MarketDataType::Trade);
        let rejecting = spawn(directory.path(), || ScriptedConnector::<false>);
        let reply = rejecting
            .set_topics(&first_strategy_name, &HashSet::from([bbo]))
            .await;
        assert!(reply.contains_key(&bbo));

        let sticky = spawn(directory.path(), || ScriptedConnector::<true>);
        assert!(
            sticky
                .set_topics(&first_strategy_name, &HashSet::from([bbo, trade]))
                .await
                .is_empty()
        );
        let reply = sticky
            .set_topics(&first_strategy_name, &HashSet::from([trade]))
            .await;
        assert!(reply.contains_key(&bbo));
        assert!(!reply.contains_key(&trade));
    }

    #[tokio::test(start_paused = true)]
    async fn unanswered_worker_times_out() {
        let first_strategy_name = StrategyName::from(FIRST_STRATEGY_NAME);
        let (commands, _receiver) = unbounded_channel();
        let worker = WorkerHandle {
            exchange: Exchange::Okx,
            commands,
        };
        let topics = HashSet::from([bitcoin_topic(MarketDataType::Bbo)]);
        let reply = worker.set_topics(&first_strategy_name, &topics).await;
        assert!(
            reply
                .values()
                .all(|reason| reason.contains("did not answer"))
        );
    }

    #[tokio::test]
    async fn stopped_worker_fails_every_topic() {
        let first_strategy_name = StrategyName::from(FIRST_STRATEGY_NAME);
        let worker = stopped_worker(Exchange::Okx);
        assert!(worker.has_stopped());
        let topics = HashSet::from([
            bitcoin_topic(MarketDataType::Bbo),
            bitcoin_topic(MarketDataType::Trade),
        ]);
        let reply = worker.set_topics(&first_strategy_name, &topics).await;
        assert_eq!(topics.len(), reply.len());
        assert!(reply.values().all(|reason| reason.contains("has stopped")));
        assert!(
            worker
                .set_topics(&first_strategy_name, &HashSet::new())
                .await
                .is_empty()
        );
    }
}
