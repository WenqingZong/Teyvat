use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::thread;
use std::time::Duration;

use anyhow::Result;
use tokio::runtime::Builder as RuntimeBuilder;
use tokio::select;
use tokio::spawn;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::sync::oneshot;
use tokio::task::yield_now;
use tokio::time::timeout;
use tracing::{info, warn};

use super::ExchangeConnector;
use layline::affinity::{CoreId, pin_current_thread};
use layline::shared_memory::{MarketDataWriter, SerializedMarketData};
use layline::types::{Exchange, MarketData, RingKey, StrategyName, Topic};

/// A command to one exchange worker.
enum WorkerCommand {
    /// Makes `topics` the strategy's whole set on this exchange.
    SetTopics(SetTopics),
}

struct SetTopics {
    strategy_name: StrategyName,
    topics: HashSet<Topic>,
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
/// A pinned worker must not park its runtime: the I/O driver is polled after every yielded task,
/// so an always-ready task keeps the worker's socket reads off the idle-CPU wake path.
const BUSY_POLL_EVENT_INTERVAL: u32 = 1;

/// Keeps a pinned worker's current-thread runtime from parking. The task is always ready, so the
/// runtime continuously polls its I/O driver and the worker thread stays at 100% CPU while the
/// worker exists.
async fn keep_worker_awake() {
    loop {
        yield_now().await;
    }
}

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
    pinned_cpu: Option<CoreId>,
    new_connector: impl FnOnce() -> Connector + Send + 'static,
) -> Result<WorkerHandle> {
    let busy_poll = pinned_cpu.is_some();
    let mut runtime_builder = RuntimeBuilder::new_current_thread();
    runtime_builder.enable_all();
    if busy_poll {
        runtime_builder.event_interval(BUSY_POLL_EVENT_INTERVAL);
    }
    let runtime = runtime_builder.build()?;
    let (commands, receiver) = unbounded_channel();
    let root_directory = root_directory.to_owned();
    thread::Builder::new()
        .name(format!("{}-worker", Connector::EXCHANGE))
        .spawn(move || {
            if let Some(cpu) = pinned_cpu {
                pin_current_thread(cpu).expect("the affinity config was validated at startup");
            }
            runtime.block_on(async {
                if busy_poll {
                    spawn(keep_worker_awake());
                }
                run_worker(root_directory, new_connector, receiver).await;
            });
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

impl StrategyRings {
    /// The strategy's writer for `ring_key`, opening the ring on first use.
    fn writer(
        &mut self,
        root_directory: &Path,
        strategy_name: &StrategyName,
        ring_key: RingKey,
    ) -> Result<&mut MarketDataWriter> {
        if let Entry::Vacant(entry) = self.writers.entry(ring_key) {
            entry.insert(MarketDataWriter::open(
                root_directory,
                strategy_name,
                ring_key,
            )?);
        }
        Ok(self
            .writers
            .get_mut(&ring_key)
            .expect("the writer was opened above"))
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
                    // WorkerCommand has one variant today, so this irrefutable let is intentional;
                    // a second variant must turn it back into a match.
                    let WorkerCommand::SetTopics(SetTopics { strategy_name, topics, reply_sender }) = command;
                    let failures = self.set_topics(&strategy_name, &topics).await;
                    if reply_sender.send(failures).is_err() {
                        warn!("{} requester went away before the reply", Connector::EXCHANGE);
                    }
                }
                data = self.connector.next_event() => self.publish(&data),
            }
            // A strategy with neither topics nor rings is gone; writers opened for a topic whose
            // venue subscription failed are kept so the next `set_topics` can reuse them.
            self.strategies
                .retain(|_, rings| !rings.topics.is_empty() || !rings.writers.is_empty());
            if self.strategies.is_empty() {
                break;
            }
        }
        self.connector.disconnect().await;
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
        let added: Vec<Topic> = topics.difference(&rings.topics).copied().collect();
        let mut opened = HashSet::new();
        for topic in added {
            // The router groups topics by exchange, so a topic of another exchange is a bug; the
            // panic stops the whole provider.
            let exchange = Connector::EXCHANGE;
            assert_eq!(
                exchange, topic.instrument.exchange,
                "{exchange} worker was sent {topic}"
            );
            match rings.writer(&self.root_directory, strategy_name, topic.ring_key()) {
                Ok(_) => {
                    opened.insert(topic);
                }
                Err(error) => {
                    failures.insert(topic, format!("{error:#}"));
                }
            }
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

    use anyhow::bail;
    use tempfile::tempdir;
    use tokio::time::sleep;

    use super::*;
    use crate::exchanges::OkxConnector;
    use layline::shared_memory::MarketDataReader;
    use layline::testing::{test_instrument, test_subscription, test_topic};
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
        spawn_worker(root_directory, false, None, new_connector)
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
