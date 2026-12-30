use std::array::from_fn;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::thread;
use std::time::Duration;

use anyhow::{Result, bail};
use strum::EnumCount;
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
use layline::shared_memory::MarketDataWriter;
use layline::types::{
    Exchange, MarketData, MarketDataType, RingKey, StrategyName, Topic, UnderlyingType,
};

/// Spot has every type except mark price, so the global writer table needs one fewer slot than
/// the full `UnderlyingType * MarketDataType` product.
const SPOT_RING_SLOT_COUNT: usize = MarketDataType::COUNT - 1;
const RING_SLOT_COUNT: usize = SPOT_RING_SLOT_COUNT + MarketDataType::COUNT;

/// The slot of this ring in the worker's writer table; `None` for the spot mark price combination,
/// which has no venue stream and no ring.
const fn writer_slot_index(ring_key: RingKey) -> Option<usize> {
    let type_index = ring_key.market_data_type.index();
    match ring_key.underlying_type {
        UnderlyingType::Spot => {
            if matches!(ring_key.market_data_type, MarketDataType::MarkPrice) {
                None
            } else if type_index > MarketDataType::MarkPrice.index() {
                Some(type_index - 1)
            } else {
                Some(type_index)
            }
        }
        UnderlyingType::Perpetual => Some(SPOT_RING_SLOT_COUNT + type_index),
    }
}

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
/// Maximum consecutive already-buffered events drained directly to shared memory before returning
/// to `select!`, bounding latency for both SBE multi-trade bursts and incoming `SetTopics` commands.
const MAX_EVENTS_PER_BATCH: usize = 32;
/// A pinned worker must not park its runtime: the I/O driver is polled after every yielded task,
/// so an always-ready task keeps socket reads off the kernel sleep/C-state wake path.
const BUSY_POLL_EVENT_INTERVAL: u32 = 1;

/// Keeps a pinned worker's current-thread runtime from parking so the core stays in C0 at full
/// frequency and polls `epoll_wait` with zero timeout, including over local relay/loopback sockets.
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

/// `MarketDataWriter` is `!Send` (exclusive raw mmap writer), so each exchange gets its own thread
/// that owns its connector and global SPMC rings. The connector need not be `Send` either.
pub(super) fn spawn_worker<Connector: ExchangeConnector>(
    root_directory: &Path,
    demo: bool,
    pinned_cpu: Option<CoreId>,
    worker_label: String,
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
    let thread_label = worker_label.clone();
    thread::Builder::new()
        .name(thread_label.clone())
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
            info!("{thread_label} stopped");
        })?;
    info!("{worker_label} started, demo: {demo}");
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
        writers: from_fn(|_| None),
    };
    worker.run(commands).await;
}

struct ExchangeWorker<Connector> {
    connector: Connector,
    root_directory: PathBuf,
    /// Per-strategy topic holdings on this exchange, used only for venue subscription ref-counting.
    strategies: HashMap<StrategyName, HashSet<Topic>>,
    /// Global SPMC writers indexed directly by the valid `(UnderlyingType, MarketDataType)`
    /// combinations (13 slots; spot has no `MarkPrice`) for O(1) publish.
    ///
    /// NOTE: One global ring is shared by every instrument of its `(Exchange, UnderlyingType,
    /// MarketDataType)`: a burst in one instrument consumes the shared 8 MiB capacity, and an
    /// overrun skips unrelated instruments for every reader. Per-instrument rings or larger rings
    /// are an option if benchmarks show this matters; not changed here.
    writers: [Option<MarketDataWriter>; RING_SLOT_COUNT],
}

impl<Connector: ExchangeConnector> ExchangeWorker<Connector> {
    async fn run(mut self, mut commands: UnboundedReceiver<WorkerCommand>) {
        loop {
            select! {
                biased;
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
                    self.strategies.retain(|_, held| !held.is_empty());
                    if self.strategies.is_empty() {
                        break;
                    }
                }
                data = self.connector.next_event() => {
                    self.publish(&data);
                    for _ in 1..MAX_EVENTS_PER_BATCH {
                        let Some(next) = self.connector.try_next_event() else {
                            break;
                        };
                        self.publish(&next);
                    }
                }
            }
        }
        // Close the command channel before `disconnect().await` so `has_stopped()` becomes true
        // immediately and no racing `SetTopics` command queues into an exiting worker.
        drop(commands);
        self.connector.disconnect().await;
    }

    fn ensure_writer(&mut self, ring_key: RingKey) -> Result<()> {
        let Some(slot) = writer_slot_index(ring_key) else {
            bail!("{ring_key} has no ring: spot has no mark price");
        };
        if self.writers[slot].is_none() {
            self.writers[slot] = Some(MarketDataWriter::open(&self.root_directory, ring_key)?);
        }
        Ok(())
    }

    /// Opens the global rings of any newly needed `RingKey`, then subscribes to topics no strategy
    /// wanted before and unsubscribes topics no strategy wants any more.
    async fn set_topics(
        &mut self,
        strategy_name: &StrategyName,
        topics: &HashSet<Topic>,
    ) -> WorkerReply {
        let mut failures = WorkerReply::new();
        let existing_topics = self
            .strategies
            .get(strategy_name)
            .cloned()
            .unwrap_or_default();
        let dropped: Vec<Topic> = existing_topics.difference(topics).copied().collect();
        let added: Vec<Topic> = topics.difference(&existing_topics).copied().collect();
        let mut opened = HashSet::new();
        for topic in added {
            // The router groups topics by exchange, so a topic of another exchange is a bug; the
            // panic stops the whole provider.
            let exchange = Connector::EXCHANGE;
            assert_eq!(
                exchange, topic.instrument.exchange,
                "{exchange} worker was sent {topic}"
            );
            match self.ensure_writer(topic.ring_key()) {
                Ok(()) => {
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

        let strategy_topics = self.strategies.entry(strategy_name.clone()).or_default();
        for topic in opened.iter().filter(|topic| !failures.contains_key(topic)) {
            let path = topic.ring_key().file_path(&self.root_directory);
            let path = path.display();
            info!("publishing {topic} to {path}");
            strategy_topics.insert(*topic);
        }
        for topic in &dropped {
            strategy_topics.remove(topic);
        }
        self.drop_unused_writers();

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

    fn drop_unused_writers(&mut self) {
        let mut active = [false; RING_SLOT_COUNT];
        for topics in self.strategies.values() {
            for topic in topics {
                if let Some(slot) = writer_slot_index(topic.ring_key()) {
                    active[slot] = true;
                }
            }
        }
        for (slot, is_active) in active.into_iter().enumerate() {
            if !is_active {
                self.writers[slot] = None;
            }
        }
    }

    /// Whether any strategy reads `topic`, so the exchange must keep sending it.
    fn is_wanted(&self, topic: &Topic) -> bool {
        self.strategies
            .values()
            .any(|topics| topics.contains(topic))
    }

    /// Writes `data` once into its global SPMC ring with O(1) array indexing and zero allocations.
    fn publish(&self, data: &MarketData) {
        let ring_key = data.topic().ring_key();
        let Some(slot) = writer_slot_index(ring_key) else {
            return;
        };
        if let Some(writer) = &self.writers[slot] {
            writer.publish(data);
        }
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::collections::HashSet;
    use std::fs::create_dir_all;
    use std::future::pending;

    use anyhow::bail;
    use strum::IntoEnumIterator;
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

    #[test]
    fn ring_slots_cover_every_valid_market_data_type_once() {
        let mut slots = HashSet::new();
        for underlying_type in [UnderlyingType::Spot, UnderlyingType::Perpetual] {
            for market_data_type in MarketDataType::iter() {
                let ring_key = RingKey {
                    exchange: Exchange::Binance,
                    underlying_type,
                    market_data_type,
                };
                if underlying_type == UnderlyingType::Spot
                    && market_data_type == MarketDataType::MarkPrice
                {
                    assert!(writer_slot_index(ring_key).is_none());
                    continue;
                }
                let slot = writer_slot_index(ring_key).expect("a valid ring key has a slot");
                assert!(slot < RING_SLOT_COUNT);
                assert!(
                    slots.insert(slot),
                    "duplicate slot {slot} for {underlying_type}/{market_data_type}"
                );
            }
        }
        assert_eq!(slots.len(), RING_SLOT_COUNT);
    }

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
        spawn_worker(
            root_directory,
            false,
            None,
            format!("{}-worker", Connector::EXCHANGE),
            new_connector,
        )
        .expect("spawning a worker is expected to not fail")
    }

    /// The distinct topics observed by a reader subscribed to `subscriptions`.
    async fn next_topics(root_directory: &Path, topics_to_read: &[Topic]) -> HashSet<Topic> {
        let subscriptions: Vec<_> = topics_to_read
            .iter()
            .map(|topic| test_subscription(root_directory, *topic))
            .collect();
        let reader =
            MarketDataReader::open(&subscriptions).expect("reader open is expected to not fail");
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
        assert!(
            topics
                .iter()
                .all(|topic| topic.ring_key().file_path(directory.path()).exists())
        );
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
            next_topics(directory.path(), &[bitcoin, ether]).await
        );
        assert_eq!(
            HashSet::from([bitcoin]),
            next_topics(directory.path(), &[bitcoin]).await
        );

        assert!(
            worker
                .set_topics(&first_strategy_name, &HashSet::from([ether]))
                .await
                .is_empty()
        );
        assert_eq!(
            HashSet::from([bitcoin]),
            next_topics(directory.path(), &[bitcoin]).await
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
            writers: from_fn(|_| None),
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
        create_dir_all(bbo.ring_key().file_path(directory.path()))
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
