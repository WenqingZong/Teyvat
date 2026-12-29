mod endpoint;
pub(crate) mod instrument_rules;
pub(super) mod kline;
mod message;
mod sbe;
mod spot_depth;
mod venue_stream;

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::future::{pending, ready};
use std::num::NonZeroU64;
use std::pin::Pin;
use std::time::Duration;

use anyhow::{Context, Error, Result, anyhow};
use secrecy::SecretString;
use strum::EnumCount;
use tokio::runtime::Handle;
use tokio::select;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::task::JoinHandle;
use tokio::time::{Instant, Sleep, sleep, sleep_until, timeout};
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, error, info, warn};

use super::ExchangeConnector;
use super::websocket::{EndpointId, EndpointSet, EndpointState, TopicsByKey};
use crate::aggregation::VolumeWeightedAveragePrice;
use crate::alert::{SendAlert, alert_and_panic, repeated_failure_alert};
use crate::exit_reason::ExitReason;
use crate::gnosis_client::{GnosisClient, GnosisSource, fetch_gnosis_or_panic};
use crate::order_book_state::{
    OrderBookError, OrderBookSnapshot, OrderBookState, OrderBookUpdate, OrderBookUpdateOutcome,
};
use crate::utils::{Clock, RealClock, to_pretty_json};
pub(crate) use endpoint::host_budgets;
use endpoint::{API_KEY_HEADER, BinanceEndpoint};
use layline::bark::Notifier;
use layline::gnosis::binance::BinanceSbeApiKey;
use layline::types::ConnectedApi;
use layline::types::{
    Bbo, Exchange, FixedDecimal, Instrument, LatencyMetric, MarketData, MarketDataType, PriceLevel,
    Side, Topic, Trade, UnderlyingType,
};
use layline::websocket::{
    Header, Heartbeat, Keepalive, ReceivedMessage, TungsteniteClient, WebSocketClient,
    WebSocketConnection, WebSocketTarget,
};
use message::{
    Request, Response, TextFrame, classify_text_frame, depth_event_to_order_book,
    event_to_market_data, kline_event_to_market_data, taker_side,
};
use sbe::{SbeDepthDiff, SbeFrame};
use spot_depth::DepthSnapshotSource;
pub(crate) use spot_depth::HttpDepthSnapshots;
use venue_stream::{
    SBE_BEST_BID_ASK_CHANNEL, SBE_DEPTH_CHANNEL, STREAM_NAME_CAPACITY, TRADE_CHANNEL, route,
    sbe_stream_name,
};

/// Binance futures ping only every ~3 minutes, so we ping idle connections ourselves.
const HEARTBEAT: Heartbeat = Heartbeat {
    ping_after_idle: Duration::from_secs(10),
    dead_after_silence: Duration::from_secs(30),
    close_timeout: Duration::from_secs(2),
    connect_timeout: Duration::from_secs(10),
    keepalive: Keepalive::PingFrame,
};
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(10);
/// A lost endpoint is restored at once, then retried after 1 s, doubling up to a minute.
const FIRST_RETRY_DELAY: Duration = Duration::from_secs(1);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(60);
/// Periodic background snapshot reconciliation interval per synced spot book (staggered, 1 in flight).
const RECONCILE_INTERVAL: Duration = Duration::from_secs(600);
const MAX_RECONCILE_BUFFER: usize = 1024;
/// Maximum consecutive frames drained from the last-active endpoint before fairly polling every
/// other endpoint, snapshot channel, reconnect channel, and timer.
const MAX_PREFERRED_STREAK: usize = 16;
const SUBSCRIBE: &str = "SUBSCRIBE";
const UNSUBSCRIBE: &str = "UNSUBSCRIBE";

enum FrameOutcome {
    None,
    Response(Response),
    Reconnect,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum SnapshotKind {
    InitialSync,
    Reconcile,
}

type SnapshotResult = (Instrument, u64, SnapshotKind, OrderBookSnapshot);
type ReconnectResult<WebSocket> = (
    BinanceEndpoint,
    usize,
    Result<WebSocketConnection<WebSocket>>,
);

pub(crate) struct BinanceConnector<
    WebSocket = TungsteniteClient,
    KeySource = GnosisClient,
    Alerter = Notifier,
    TimeSource = RealClock,
    SnapshotsSource = HttpDepthSnapshots,
> {
    demo: bool,
    key_source: KeySource,
    alert: Alerter,
    clock: TimeSource,
    /// Indexed by `BinanceEndpoint::index`, sharded automatically when a connection hits its stream limit.
    endpoint_set: BinanceEndpointSet<WebSocket>,
    /// The SBE API key, fetched on first need.
    sbe_api_key: Option<SecretString>,
    /// Parsed but not yet handed out; one SBE frame can carry several trades.
    pending: VecDeque<MarketData>,
    next_request_id: u64,
    snapshot_source: SnapshotsSource,
    snapshot_sender: UnboundedSender<SnapshotResult>,
    snapshot_results: UnboundedReceiver<SnapshotResult>,
    reconnect_sender: UnboundedSender<ReconnectResult<WebSocket>>,
    reconnect_results: UnboundedReceiver<ReconnectResult<WebSocket>>,
    spot_books: HashMap<Instrument, SpotBook>,
    /// At most one spot book reconciles against a background REST snapshot at a time.
    reconciling_instrument: Option<Instrument>,
    /// The `(endpoint, shard)` that last produced a frame, tried first on bursts up to `MAX_PREFERRED_STREAK`.
    preferred_endpoint: Option<(BinanceEndpoint, usize)>,
    preferred_streak: usize,
    /// Persistent timer armed to the earliest restore, restore-timeout, or reconciliation deadline
    /// so the frame receive hot path touches no clock, no `HashMap` scan, and no Tokio timer wheel.
    housekeeping_timer: Pin<Box<Sleep>>,
    housekeeping_armed: bool,
    /// Reusable scratch buffers for single-pass zero-allocation SBE depth diff validation and apply.
    scratch_bids: Vec<PriceLevel>,
    scratch_asks: Vec<PriceLevel>,
    /// Non-hot work (depth snapshots, background reconnects, and phone alerts) runs here.
    background_runtime: Handle,
}

const ENDPOINT_COUNT: usize = BinanceEndpoint::COUNT;

type BinanceEndpointSet<WebSocket> = EndpointSet<ENDPOINT_COUNT, BinanceEndpoint, WebSocket>;

impl EndpointId for BinanceEndpoint {
    fn index(self) -> usize {
        BinanceEndpoint::index(self)
    }

    fn from_index(index: usize) -> Self {
        BinanceEndpoint::from_repr(index).expect("every index below COUNT is an endpoint")
    }
}

/// One spot book and its background snapshot/reconciliation state; merging lives in `OrderBookState`.
struct SpotBook {
    state: OrderBookState,
    snapshot_task: Option<JoinHandle<()>>,
    /// Incremented on every reset/resync so late snapshots from before a disconnect are discarded.
    sync_generation: u64,
    sync_failures: u32,
    next_reconcile_at: Instant,
    reconcile_buffer: Vec<OrderBookUpdate>,
}

impl SpotBook {
    fn new(instrument: Instrument) -> Self {
        Self {
            state: OrderBookState::new(instrument),
            snapshot_task: None,
            sync_generation: 0,
            sync_failures: 0,
            next_reconcile_at: Instant::now() + RECONCILE_INTERVAL,
            reconcile_buffer: Vec::new(),
        }
    }

    fn reset(&mut self) {
        self.sync_generation += 1;
        if let Some(task) = self.snapshot_task.take() {
            task.abort();
        }
        self.state.reset();
        self.sync_failures = 0;
        self.reconcile_buffer.clear();
    }
}

impl Drop for SpotBook {
    fn drop(&mut self) {
        if let Some(task) = self.snapshot_task.take() {
            task.abort();
        }
    }
}

impl<WebSocket, KeySource, Alerter, TimeSource, SnapshotsSource> ExchangeConnector
    for BinanceConnector<WebSocket, KeySource, Alerter, TimeSource, SnapshotsSource>
where
    WebSocket: WebSocketClient + 'static,
    KeySource: GnosisSource,
    Alerter: SendAlert + Clone + Send + 'static,
    TimeSource: Clock,
    SnapshotsSource: DepthSnapshotSource,
{
    const EXCHANGE: Exchange = Exchange::Binance;
    // Edited by hand: list every venue API this connector calls.
    const CONNECTED_APIS: &'static [ConnectedApi] = endpoint::CONNECTED_APIS;

    /// Fails the whole batch if any endpoint fails, unsubscribing what the batch already subscribed.
    /// An endpoint that cannot be connected to stops the provider instead: see `connect_or_panic`.
    async fn subscribe(&mut self, topics: &HashSet<Topic>) -> Result<()> {
        let streams_by_endpoint = group_streams_by_endpoint(topics);
        info!("subscribing {}", describe_streams(&streams_by_endpoint));
        let mut subscribed = Vec::new();
        for (endpoint, streams) in streams_by_endpoint {
            match self.subscribe_streams(endpoint, &streams).await {
                Ok(()) => subscribed.push((endpoint, streams)),
                Err(error) => {
                    for (endpoint, streams) in subscribed {
                        if let Err(error) = self.unsubscribe_streams(endpoint, &streams).await {
                            warn!("failed to roll back {endpoint}: {error:#}");
                        }
                    }
                    return Err(error.context(endpoint.to_string()));
                }
            }
        }
        for topic in topics {
            if is_spot_order_book(topic) {
                self.start_spot_book(topic.instrument);
            }
        }
        Ok(())
    }

    async fn unsubscribe(&mut self, topics: &HashSet<Topic>) -> Result<()> {
        let streams_by_endpoint = group_streams_by_endpoint(topics);
        info!("unsubscribing {}", describe_streams(&streams_by_endpoint));
        let mut first_error_option = None;
        for (endpoint, streams) in streams_by_endpoint {
            if let Err(error) = self.unsubscribe_streams(endpoint, &streams).await {
                first_error_option.get_or_insert(error.context(endpoint.to_string()));
            }
        }
        for topic in topics {
            if is_spot_order_book(topic) {
                self.spot_books.remove(&topic.instrument);
                if self.reconciling_instrument == Some(topic.instrument) {
                    self.reconciling_instrument = None;
                }
            }
        }
        self.arm_housekeeping_timer();
        first_error_option.map_or(Ok(()), Err)
    }

    fn try_next_event(&mut self) -> Option<MarketData> {
        self.pending.pop_front()
    }

    async fn next_event(&mut self) -> MarketData {
        loop {
            if let Some(market_data) = self.pending.pop_front() {
                return market_data;
            }
            if self.try_handle_preferred().await {
                continue;
            }
            let housekeeping_armed = self.housekeeping_armed;
            let (endpoint, shard_index, message_result) = {
                let clock = &self.clock;
                let housekeeping_timer = &mut self.housekeeping_timer;
                let [
                    (spot_sbe_0, mut spot_sbe_1),
                    (spot_json_0, mut spot_json_1),
                    (futures_public_0, mut futures_public_1),
                    (futures_market_0, mut futures_market_1),
                ] = self.endpoint_set.shards_pair_mut();
                let spot_sbe_0_connected = spot_sbe_0.connection.is_connected();
                let spot_sbe_1_connected = shard_connected(&spot_sbe_1);
                let spot_json_0_connected = spot_json_0.connection.is_connected();
                let spot_json_1_connected = shard_connected(&spot_json_1);
                let futures_public_0_connected = futures_public_0.connection.is_connected();
                let futures_public_1_connected = shard_connected(&futures_public_1);
                let futures_market_0_connected = futures_market_0.connection.is_connected();
                let futures_market_1_connected = shard_connected(&futures_market_1);
                select! {
                    message_result = spot_sbe_0.connection.next_message(clock), if spot_sbe_0_connected => {
                        (BinanceEndpoint::SpotSbe, 0, message_result)
                    }
                    message_result = futures_public_0.connection.next_message(clock), if futures_public_0_connected => {
                        (BinanceEndpoint::FuturesPublic, 0, message_result)
                    }
                    message_result = futures_market_0.connection.next_message(clock), if futures_market_0_connected => {
                        (BinanceEndpoint::FuturesMarket, 0, message_result)
                    }
                    message_result = spot_json_0.connection.next_message(clock), if spot_json_0_connected => {
                        (BinanceEndpoint::SpotJson, 0, message_result)
                    }
                    message_result = next_optional_shard(&mut spot_sbe_1, clock), if spot_sbe_1_connected => {
                        (BinanceEndpoint::SpotSbe, 1, message_result)
                    }
                    message_result = next_optional_shard(&mut futures_public_1, clock), if futures_public_1_connected => {
                        (BinanceEndpoint::FuturesPublic, 1, message_result)
                    }
                    message_result = next_optional_shard(&mut futures_market_1, clock), if futures_market_1_connected => {
                        (BinanceEndpoint::FuturesMarket, 1, message_result)
                    }
                    message_result = next_optional_shard(&mut spot_json_1, clock), if spot_json_1_connected => {
                        (BinanceEndpoint::SpotJson, 1, message_result)
                    }
                    snapshot_option = self.snapshot_results.recv() => {
                        if let Some((instrument, generation, kind, snapshot)) = snapshot_option {
                            self.handle_snapshot_result(instrument, generation, kind, snapshot);
                        }
                        continue;
                    }
                    reconnect_option = self.reconnect_results.recv() => {
                        if let Some((endpoint, shard_index, connect_result)) = reconnect_option {
                            self.handle_reconnect_result(endpoint, shard_index, connect_result).await;
                        }
                        continue;
                    }
                    () = housekeeping_timer, if housekeeping_armed => {
                        self.run_housekeeping().await;
                        continue;
                    }
                    else => pending().await,
                }
            };
            self.preferred_endpoint = Some((endpoint, shard_index));
            self.preferred_streak = 1;
            self.handle_received(endpoint, shard_index, message_result)
                .await;
        }
    }

    async fn disconnect(&mut self) {
        self.endpoint_set.disconnect_all().await;
        self.housekeeping_armed = false;
    }
}

impl<WebSocket, KeySource, Alerter, TimeSource, SnapshotsSource>
    BinanceConnector<WebSocket, KeySource, Alerter, TimeSource, SnapshotsSource>
where
    WebSocket: WebSocketClient + 'static,
    KeySource: GnosisSource,
    Alerter: SendAlert + Clone + Send + 'static,
    TimeSource: Clock,
    SnapshotsSource: DepthSnapshotSource,
{
    pub(super) fn new(
        demo: bool,
        create_websocket: impl FnMut(BinanceEndpoint) -> WebSocket + 'static,
        key_source: KeySource,
        alert: Alerter,
        clock: TimeSource,
        snapshot_source: SnapshotsSource,
        background_runtime: Handle,
    ) -> Self {
        info!("BinanceConnector::new is called, demo: {demo}");
        let endpoints = EndpointSet::new(create_websocket, HEARTBEAT);
        let (snapshot_sender, snapshot_results) = unbounded_channel();
        let (reconnect_sender, reconnect_results) = unbounded_channel();
        Self {
            demo,
            key_source,
            alert,
            clock,
            endpoint_set: endpoints,
            sbe_api_key: None,
            pending: VecDeque::new(),
            next_request_id: 1,
            snapshot_source,
            snapshot_sender,
            snapshot_results,
            reconnect_sender,
            reconnect_results,
            spot_books: HashMap::new(),
            reconciling_instrument: None,
            preferred_endpoint: None,
            preferred_streak: 0,
            housekeeping_timer: Box::pin(sleep_until(Instant::now())),
            housekeeping_armed: false,
            scratch_bids: Vec::with_capacity(64),
            scratch_asks: Vec::with_capacity(64),
            background_runtime,
        }
    }

    fn arm_housekeeping_timer(&mut self) {
        let deadline_option = min_instant(
            min_instant(
                self.endpoint_set.next_restore_at(),
                self.endpoint_set.next_restore_timeout(),
            ),
            self.next_reconcile_at(),
        );
        match deadline_option {
            Some(deadline) => {
                self.housekeeping_timer.as_mut().reset(deadline);
                self.housekeeping_armed = true;
            }
            None => {
                self.housekeeping_armed = false;
            }
        }
    }

    async fn run_housekeeping(&mut self) {
        let now = Instant::now();
        self.expire_restore_requests(now).await;
        if self
            .endpoint_set
            .next_restore_at()
            .is_some_and(|scheduled_at| scheduled_at <= now)
        {
            self.restore_due_endpoints().await;
        }
        self.maybe_start_reconciliation(now);
        self.arm_housekeeping_timer();
    }

    fn start_spot_book(&mut self, instrument: Instrument) {
        if self.spot_books.contains_key(&instrument) {
            return;
        }
        self.spot_books
            .insert(instrument, SpotBook::new(instrument));
    }

    fn request_snapshot(&mut self, instrument: Instrument, delay: Duration, kind: SnapshotKind) {
        let Some(book) = self.spot_books.get_mut(&instrument) else {
            return;
        };
        if book.snapshot_task.is_some()
            || (kind == SnapshotKind::InitialSync && !book.state.has_buffered_updates())
        {
            return;
        }
        let generation = book.sync_generation;
        let source = self.snapshot_source.clone();
        let sender = self.snapshot_sender.clone();
        let alert = self.alert.clone();
        let background_runtime = self.background_runtime.clone();
        book.snapshot_task = Some(background_runtime.spawn(fetch_snapshot_until_success(
            source, alert, sender, instrument, generation, kind, delay,
        )));
    }

    fn next_reconcile_at(&self) -> Option<Instant> {
        if self.reconciling_instrument.is_some() {
            return None;
        }
        self.spot_books
            .values()
            .filter(|book| book.state.is_synced() && book.snapshot_task.is_none())
            .map(|book| book.next_reconcile_at)
            .min()
    }

    fn maybe_start_reconciliation(&mut self, now: Instant) {
        if self.reconciling_instrument.is_some() {
            return;
        }
        let due_instrument = self
            .spot_books
            .iter()
            .filter(|(_, book)| {
                book.state.is_synced()
                    && book.snapshot_task.is_none()
                    && book.next_reconcile_at <= now
            })
            .min_by_key(|(_, book)| book.next_reconcile_at)
            .map(|(instrument, _)| *instrument);
        let Some(instrument) = due_instrument else {
            return;
        };
        if let Some(book) = self.spot_books.get_mut(&instrument) {
            book.reconcile_buffer.clear();
            book.next_reconcile_at = now + RECONCILE_INTERVAL;
        }
        self.reconciling_instrument = Some(instrument);
        self.request_snapshot(instrument, Duration::ZERO, SnapshotKind::Reconcile);
    }

    fn handle_snapshot_result(
        &mut self,
        instrument: Instrument,
        generation: u64,
        kind: SnapshotKind,
        snapshot: OrderBookSnapshot,
    ) {
        self.apply_snapshot_result(instrument, generation, kind, snapshot);
        self.arm_housekeeping_timer();
    }

    fn apply_snapshot_result(
        &mut self,
        instrument: Instrument,
        generation: u64,
        kind: SnapshotKind,
        snapshot: OrderBookSnapshot,
    ) {
        let Some(book) = self.spot_books.get_mut(&instrument) else {
            if self.reconciling_instrument == Some(instrument) {
                self.reconciling_instrument = None;
            }
            return;
        };
        if book.sync_generation != generation {
            debug!("discarding stale spot depth snapshot for {instrument} (gen {generation})");
            return;
        }
        book.snapshot_task = None;

        if kind == SnapshotKind::Reconcile {
            if self.reconciling_instrument == Some(instrument) {
                self.reconciling_instrument = None;
            }
            // FIXME: when no WS diff arrives during the snapshot fetch, reconcile_buffer is empty
            // and shadow.apply_snapshot returns NoBufferedUpdates, so drift is silently skipped
            // until the next 10-minute cycle.
            let buffered = std::mem::take(&mut book.reconcile_buffer);
            if !book.state.is_synced() {
                // FIXME: a depth gap during reconciliation resets the book and requests an
                // InitialSync snapshot, but that request is dropped while the reconcile task
                // occupies snapshot_task. This early return leaves the book unsynced until its
                // update buffer overflows.
                return;
            }
            let mut shadow = OrderBookState::new(instrument);
            for update in buffered {
                shadow.apply_update(update);
            }
            match shadow.apply_snapshot(snapshot) {
                Ok(reconciled) if shadow.last_sequence() == book.state.last_sequence() => {
                    if !book.state.top_levels_match(&shadow) {
                        let sequence = reconciled.sequence;
                        warn!(
                            "spot order book drift detected for {instrument} at sequence {sequence}; applying reconciled book"
                        );
                        book.state = shadow;
                        self.pending.push_back(MarketData::OrderBook(reconciled));
                    }
                }
                Ok(_) | Err(_) => {
                    debug!("skipping spot order book reconciliation cycle for {instrument}");
                }
            }
            return;
        }

        let outcome = book.state.apply_snapshot(snapshot);
        match outcome {
            Ok(order_book) => {
                book.sync_failures = 0;
                book.next_reconcile_at = Instant::now() + RECONCILE_INTERVAL;
                self.pending.push_back(MarketData::OrderBook(order_book));
            }
            Err(
                OrderBookError::NoBufferedUpdates { .. } | OrderBookError::SnapshotAhead { .. },
            ) => {
                debug!("waiting for another {instrument} spot depth diff before the next snapshot");
            }
            Err(error) => {
                book.sync_failures += 1;
                let failures = book.sync_failures;
                let delay = retry_delay(failures);
                warn!(
                    "cannot sync the {instrument} spot order book: {error}; retrying in {delay:?}"
                );
                if let Some((title, body)) = repeated_failure_alert(
                    &format!("Sync Binance Spot Depth for {instrument}"),
                    failures,
                    &error.to_string(),
                ) {
                    let alert = self.alert.clone();
                    let background_runtime = self.background_runtime.clone();
                    background_runtime.spawn(async move {
                        alert.send_alert(&title, &body).await;
                    });
                }
                self.request_snapshot(instrument, delay, SnapshotKind::InitialSync);
            }
        }
    }

    fn apply_spot_depth_diff(
        &mut self,
        endpoint: BinanceEndpoint,
        instrument: Instrument,
        diff: &SbeDepthDiff<'_>,
        latency_metric: LatencyMetric,
    ) {
        let is_reconciling = self.reconciling_instrument == Some(instrument);
        let is_synced = self
            .spot_books
            .get(&instrument)
            .is_some_and(|book| book.state.is_synced());
        let outcome = if is_synced && !is_reconciling {
            self.scratch_bids.clear();
            for level_result in diff.bids() {
                match level_result {
                    Ok(level) => self.scratch_bids.push(PriceLevel::from(level)),
                    Err(error) => {
                        let symbol = diff.symbol;
                        warn!("dropping a {symbol} depth diff from {endpoint}: {error:#}");
                        self.reset_spot_book(instrument);
                        return;
                    }
                }
            }
            self.scratch_asks.clear();
            for level_result in diff.asks() {
                match level_result {
                    Ok(level) => self.scratch_asks.push(PriceLevel::from(level)),
                    Err(error) => {
                        let symbol = diff.symbol;
                        warn!("dropping a {symbol} depth diff from {endpoint}: {error:#}");
                        self.reset_spot_book(instrument);
                        return;
                    }
                }
            }
            let Some(book) = self.spot_books.get_mut(&instrument) else {
                return;
            };
            book.state.apply_synced_update(
                diff.first_update_id,
                diff.last_update_id,
                Some(diff.event_time_nanoseconds),
                latency_metric,
                self.scratch_bids.iter().copied(),
                self.scratch_asks.iter().copied(),
            )
        } else {
            let update = match depth_update_from_sbe(diff, latency_metric) {
                Ok(update) => update,
                Err(error) => {
                    let symbol = diff.symbol;
                    warn!("dropping a {symbol} depth diff from {endpoint}: {error:#}");
                    self.reset_spot_book(instrument);
                    return;
                }
            };
            let Some(book) = self.spot_books.get_mut(&instrument) else {
                return;
            };
            if is_reconciling && book.reconcile_buffer.len() < MAX_RECONCILE_BUFFER {
                book.reconcile_buffer.push(update.clone());
            }
            book.state.apply_update(update)
        };
        match outcome {
            OrderBookUpdateOutcome::Published {
                exchange_time_nanoseconds,
                latency_metric,
            } => {
                if let Some(book) = self.spot_books.get(&instrument) {
                    self.pending.push_back(MarketData::OrderBook(
                        book.state
                            .order_book(exchange_time_nanoseconds, latency_metric),
                    ));
                }
            }
            OrderBookUpdateOutcome::Buffered => {
                self.request_snapshot(instrument, Duration::ZERO, SnapshotKind::InitialSync);
            }
            OrderBookUpdateOutcome::Ignored => {}
            OrderBookUpdateOutcome::NeedsSnapshot => {
                self.request_snapshot(instrument, Duration::ZERO, SnapshotKind::InitialSync);
            }
            OrderBookUpdateOutcome::CrossedBook { best_bid, best_ask } => {
                warn!(
                    "crossed spot order book for {instrument} (best bid {best_bid} >= best ask {best_ask}); resyncing"
                );
                self.reset_spot_book(instrument);
            }
        }
    }

    fn reset_spot_book(&mut self, instrument: Instrument) {
        if self.reconciling_instrument == Some(instrument) {
            self.reconciling_instrument = None;
        }
        if let Some(book) = self.spot_books.get_mut(&instrument) {
            book.reset();
        }
        self.arm_housekeeping_timer();
    }

    fn resync_spot_books(&mut self) {
        self.reconciling_instrument = None;
        let instruments: Vec<Instrument> = self.spot_books.keys().copied().collect();
        for instrument in instruments {
            if let Some(book) = self.spot_books.get_mut(&instrument) {
                book.reset();
            }
        }
        self.arm_housekeeping_timer();
    }

    fn shard_mut(
        &mut self,
        endpoint: BinanceEndpoint,
        shard_index: usize,
    ) -> &mut EndpointState<WebSocket> {
        self.endpoint_set.shard_mut(endpoint, shard_index)
    }

    #[cfg(test)]
    fn endpoint_state(&self, endpoint: BinanceEndpoint) -> &EndpointState<WebSocket> {
        self.endpoint_set.shard(endpoint, 0)
    }

    async fn subscribe_streams(
        &mut self,
        endpoint: BinanceEndpoint,
        streams: &TopicsByKey,
    ) -> Result<()> {
        for (shard_index, added_keys) in self.endpoint_set.record_topics(
            endpoint,
            streams,
            endpoint.max_streams_per_connection(),
        ) {
            let keys: Vec<String> = {
                let state = self.shard_mut(endpoint, shard_index);
                if state.restore_plan.is_some() || !state.connection.is_connected() {
                    state.topics_by_key.keys().cloned().collect()
                } else {
                    added_keys
                }
            };
            if !self
                .shard_mut(endpoint, shard_index)
                .connection
                .is_connected()
            {
                self.connect_or_panic(endpoint, shard_index).await;
            }
            match self.request(endpoint, shard_index, SUBSCRIBE, &keys).await {
                Ok(()) => {
                    self.endpoint_set.clear_restore(endpoint, shard_index);
                    self.arm_housekeeping_timer();
                }
                Err(error) => {
                    // Fail the shard that rejected the batch, then roll back every shard it touched.
                    self.fail(endpoint, shard_index).await;
                    if let Err(rollback_error) = self.unsubscribe_streams(endpoint, streams).await {
                        warn!("failed to roll back {endpoint}: {rollback_error:#}");
                    }
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    async fn unsubscribe_streams(
        &mut self,
        endpoint: BinanceEndpoint,
        streams: &TopicsByKey,
    ) -> Result<()> {
        let removed_by_shard = self.endpoint_set.forget_topics(endpoint, streams);
        if removed_by_shard.is_empty() {
            return Ok(());
        }
        let mut first_error_option = None;
        for (shard_index, removed) in removed_by_shard {
            if self
                .shard_mut(endpoint, shard_index)
                .topics_by_key
                .is_empty()
            {
                self.endpoint_set.clear_restore(endpoint, shard_index);
                self.arm_housekeeping_timer();
                let state = self.shard_mut(endpoint, shard_index);
                if state.connection.is_connected() {
                    state.connection.close().await;
                }
                continue;
            }
            if !self
                .shard_mut(endpoint, shard_index)
                .connection
                .is_connected()
            {
                continue;
            }
            if let Err(error) = self
                .request(endpoint, shard_index, UNSUBSCRIBE, &removed)
                .await
            {
                self.fail(endpoint, shard_index).await;
                first_error_option.get_or_insert(error);
            }
        }
        self.endpoint_set.prune_empty_shards(endpoint);
        first_error_option.map_or(Ok(()), Err)
    }

    async fn fail(&mut self, endpoint: BinanceEndpoint, shard_index: usize) {
        let state = self.shard_mut(endpoint, shard_index);
        state.restoring = false;
        state.pending_restore_request = None;
        if state.connection.is_connected() {
            state.connection.close().await;
        }
        self.endpoint_set.schedule_restore(
            endpoint,
            shard_index,
            FIRST_RETRY_DELAY,
            MAX_RETRY_DELAY,
        );
        self.arm_housekeeping_timer();
    }

    fn lost(&mut self, endpoint: BinanceEndpoint, shard_index: usize, error: &Error) {
        let (url, streams) = {
            let endpoint_state = self.endpoint_set.shard(endpoint, shard_index);
            (
                endpoint_state.connection.url().to_owned(),
                endpoint_state.topics_by_key.len(),
            )
        };
        error!("lost {endpoint} connection to {url}: {error:#}; restoring its {streams} streams");
        self.endpoint_set
            .schedule_immediate_restore(endpoint, shard_index);
        self.arm_housekeeping_timer();
    }

    /// Launches non-blocking background TCP/TLS/WS reconnects on `background_runtime` so a slow
    /// or hung endpoint never stalls live market data on other endpoints.
    async fn restore_due_endpoints(&mut self) {
        let due = self.endpoint_set.due_shards(Instant::now());
        for (endpoint, shard_index) in due {
            if self
                .endpoint_set
                .shard(endpoint, shard_index)
                .topics_by_key
                .is_empty()
            {
                self.endpoint_set.clear_restore(endpoint, shard_index);
                continue;
            }
            let header_option = match endpoint {
                BinanceEndpoint::SpotSbe => Some(Header {
                    name: API_KEY_HEADER,
                    value: self.sbe_api_key().await,
                }),
                BinanceEndpoint::SpotJson
                | BinanceEndpoint::FuturesPublic
                | BinanceEndpoint::FuturesMarket => None,
            };
            self.shard_mut(endpoint, shard_index).restoring = true;
            let client = self.endpoint_set.new_client(endpoint);
            let url = endpoint.url(self.demo);
            let sender = self.reconnect_sender.clone();
            self.background_runtime.spawn(async move {
                let mut connection = WebSocketConnection::new(client, HEARTBEAT);
                let connect_result = connection
                    .connect(&WebSocketTarget::new(url), header_option)
                    .await;
                let _ = sender.send((endpoint, shard_index, connect_result.map(|()| connection)));
            });
        }
    }

    async fn handle_reconnect_result(
        &mut self,
        endpoint: BinanceEndpoint,
        shard_index: usize,
        connect_result: Result<WebSocketConnection<WebSocket>>,
    ) {
        if shard_index >= self.endpoint_set.shards(endpoint).len() {
            return;
        }
        self.shard_mut(endpoint, shard_index).restoring = false;
        let names: Vec<String> = self
            .endpoint_set
            .shard(endpoint, shard_index)
            .topics_by_key
            .keys()
            .cloned()
            .collect();
        if names.is_empty() {
            self.endpoint_set.clear_restore(endpoint, shard_index);
            return;
        }
        let new_connection = match connect_result {
            Ok(connection) => connection,
            Err(error) => {
                self.record_restore_failure(endpoint, shard_index, &error)
                    .await;
                return;
            }
        };
        let state = self.shard_mut(endpoint, shard_index);
        state.connection = new_connection;
        state.last_request_sent_at = None;
        let id = self.next_request_id;
        self.next_request_id += 1;
        let request = Request {
            method: SUBSCRIBE,
            params: &names,
            id,
        };
        let text = match serde_json::to_string(&request) {
            Ok(text) => text,
            Err(error) => {
                self.record_restore_failure(endpoint, shard_index, &error.into())
                    .await;
                return;
            }
        };
        let pretty = to_pretty_json(&request);
        info!("sending to {endpoint}:\n{pretty}");
        let state = self.shard_mut(endpoint, shard_index);
        state.last_request_sent_at = Some(Instant::now());
        if let Err(error) = state.connection.send_text(text).await {
            self.record_restore_failure(endpoint, shard_index, &error)
                .await;
            return;
        }
        self.shard_mut(endpoint, shard_index)
            .pending_restore_request = Some((id, Instant::now() + RESPONSE_TIMEOUT));
        self.arm_housekeeping_timer();
    }

    async fn expire_restore_requests(&mut self, now: Instant) {
        let expired = self.endpoint_set.expired_restore_requests(now);
        for (endpoint, shard_index) in expired {
            self.shard_mut(endpoint, shard_index)
                .pending_restore_request = None;
            let error = anyhow!("no answer to {SUBSCRIBE} within {RESPONSE_TIMEOUT:?}");
            self.record_restore_failure(endpoint, shard_index, &error)
                .await;
        }
    }

    async fn record_restore_failure(
        &mut self,
        endpoint: BinanceEndpoint,
        shard_index: usize,
        error: &Error,
    ) {
        self.fail(endpoint, shard_index).await;
        let failures = self.endpoint_set.restore_failures(endpoint, shard_index);
        let next_retry_delay = retry_delay(failures);
        error!(
            "failed to restore {endpoint} ({failures} in a row): {error:#}; retrying in {next_retry_delay:?}"
        );
        if let Some((title, body)) = repeated_failure_alert(
            &format!("Restore Binance {endpoint}"),
            failures,
            &format!("{error:#}"),
        ) {
            let alert = self.alert.clone();
            self.background_runtime.spawn(async move {
                alert.send_alert(&title, &body).await;
            });
        }
    }

    async fn connect(&mut self, endpoint: BinanceEndpoint, shard_index: usize) -> Result<()> {
        let header_option = match endpoint {
            BinanceEndpoint::SpotSbe => Some(Header {
                name: API_KEY_HEADER,
                value: self.sbe_api_key().await,
            }),
            BinanceEndpoint::SpotJson
            | BinanceEndpoint::FuturesPublic
            | BinanceEndpoint::FuturesMarket => None,
        };
        let url = endpoint.url(self.demo);
        let state = self.shard_mut(endpoint, shard_index);
        state.last_request_sent_at = None;
        state
            .connection
            .connect(&WebSocketTarget::new(url), header_option)
            .await
    }

    async fn connect_or_panic(&mut self, endpoint: BinanceEndpoint, shard_index: usize) {
        if let Err(error) = self.connect(endpoint, shard_index).await {
            match alert_and_panic(
                &self.alert,
                &format!("Market Data Provider Cannot Connect to Binance {endpoint}"),
                &format!("cannot connect to Binance {endpoint}: {error:#}"),
                ExitReason::ExchangeUnreachable,
            )
            .await {}
        }
    }

    /// Asks Phanes only when an SBE stream really needs the key, once; alerts and panics if that fails.
    async fn sbe_api_key(&mut self) -> SecretString {
        if let Some(api_key) = &self.sbe_api_key {
            return api_key.clone();
        }
        let sbe_api_key: BinanceSbeApiKey =
            fetch_gnosis_or_panic(&self.key_source, &self.alert, self.demo).await;
        self.sbe_api_key = Some(sbe_api_key.api_key());
        sbe_api_key.api_key()
    }

    /// Sends one request (paced to stay under Binance's per-connection WS control-frame rate limit)
    /// and waits for its answer; events arriving meanwhile are queued as usual.
    async fn request(
        &mut self,
        endpoint: BinanceEndpoint,
        shard_index: usize,
        method: &str,
        names: &[String],
    ) -> Result<()> {
        let min_interval = endpoint.min_request_interval();
        if let Some(last_sent_at) = self.shard_mut(endpoint, shard_index).last_request_sent_at {
            let earliest = last_sent_at + min_interval;
            if earliest > Instant::now() {
                sleep_until(earliest).await;
            }
        }
        let id = self.next_request_id;
        self.next_request_id += 1;
        let request = Request {
            method,
            params: names,
            id,
        };
        let text = serde_json::to_string(&request)?;
        let pretty = to_pretty_json(&request);
        info!("sending to {endpoint}:\n{pretty}");
        let state = self.shard_mut(endpoint, shard_index);
        state.last_request_sent_at = Some(Instant::now());
        state.connection.send_text(text).await?;
        let answer = timeout(
            RESPONSE_TIMEOUT,
            self.await_response(endpoint, shard_index, id),
        )
        .await
        .map_err(|_| anyhow!("no answer to {method} within {RESPONSE_TIMEOUT:?}"))?;
        match &answer {
            Ok(()) => info!("{endpoint} accepted {method} {id}"),
            Err(error) => warn!("{endpoint} refused {method} {id}: {error:#}"),
        }
        answer
    }

    async fn await_response(
        &mut self,
        endpoint: BinanceEndpoint,
        shard_index: usize,
        id: u64,
    ) -> Result<()> {
        loop {
            let received = {
                let clock = &self.clock;
                let state = self.endpoint_set.shard_mut(endpoint, shard_index);
                state.connection.next_message(clock).await?
            };
            match self.handle_frame(endpoint, shard_index, received) {
                FrameOutcome::Response(Response {
                    id: Some(response_id),
                    error: error_option,
                }) if response_id == id => {
                    return error_option.map_or(Ok(()), |error| Err(anyhow!("{error}")));
                }
                FrameOutcome::Response(response) => log_stray_response(endpoint, &response),
                FrameOutcome::Reconnect => {
                    self.shard_mut(endpoint, shard_index)
                        .connection
                        .close()
                        .await;
                    self.lost(endpoint, shard_index, &anyhow!("venue asked to reconnect"));
                    return Err(anyhow!("venue asked to reconnect"));
                }
                FrameOutcome::None => {}
            }
        }
    }

    async fn try_poll_shard(
        &mut self,
        endpoint: BinanceEndpoint,
        shard_index: usize,
    ) -> Option<Result<ReceivedMessage>> {
        if shard_index >= self.endpoint_set.shards(endpoint).len() {
            return None;
        }
        let clock = &self.clock;
        let state = self.endpoint_set.shard_mut(endpoint, shard_index);
        if !state.connection.is_connected() {
            return None;
        }
        select! {
            biased;
            message_result = state.connection.next_message(clock) => Some(message_result),
            () = ready(()) => None,
        }
    }

    async fn try_handle_preferred(&mut self) -> bool {
        let Some((preferred_endpoint, preferred_shard)) = self.preferred_endpoint else {
            return false;
        };
        if self.preferred_streak >= MAX_PREFERRED_STREAK {
            self.preferred_streak = 0;
            for step in 1..ENDPOINT_COUNT {
                let other = BinanceEndpoint::from_index(
                    (preferred_endpoint.index() + step) % ENDPOINT_COUNT,
                );
                let shard_count = self.endpoint_set.shards(other).len();
                for other_shard in 0..shard_count {
                    if let Some(message_result) = self.try_poll_shard(other, other_shard).await {
                        self.preferred_endpoint = Some((other, other_shard));
                        self.preferred_streak = 1;
                        self.handle_received(other, other_shard, message_result)
                            .await;
                        return true;
                    }
                }
            }
            return false;
        }
        let Some(message_result) = self
            .try_poll_shard(preferred_endpoint, preferred_shard)
            .await
        else {
            self.preferred_endpoint = None;
            self.preferred_streak = 0;
            return false;
        };
        self.preferred_streak += 1;
        self.handle_received(preferred_endpoint, preferred_shard, message_result)
            .await;
        true
    }

    async fn handle_received(
        &mut self,
        endpoint: BinanceEndpoint,
        shard_index: usize,
        message_result: Result<ReceivedMessage>,
    ) {
        match message_result {
            Ok(received) => match self.handle_frame(endpoint, shard_index, received) {
                FrameOutcome::Response(response) => {
                    let matches_restore = self
                        .shard_mut(endpoint, shard_index)
                        .pending_restore_request
                        .is_some_and(|(id, _)| response.id == Some(id));
                    if !matches_restore {
                        log_stray_response(endpoint, &response);
                        return;
                    }
                    self.shard_mut(endpoint, shard_index)
                        .pending_restore_request = None;
                    match response.error {
                        None => {
                            let stream_count = self
                                .endpoint_set
                                .shard(endpoint, shard_index)
                                .topics_by_key
                                .len();
                            info!("restored {endpoint} with {stream_count} streams");
                            self.endpoint_set.clear_restore(endpoint, shard_index);
                            self.arm_housekeeping_timer();
                            if endpoint == BinanceEndpoint::SpotSbe {
                                self.resync_spot_books();
                            }
                        }
                        Some(error) => {
                            self.record_restore_failure(endpoint, shard_index, &anyhow!("{error}"))
                                .await;
                        }
                    }
                }
                FrameOutcome::Reconnect => {
                    self.shard_mut(endpoint, shard_index)
                        .connection
                        .close()
                        .await;
                    self.lost(endpoint, shard_index, &anyhow!("venue asked to reconnect"));
                }
                FrameOutcome::None => {}
            },
            Err(error) => {
                if self
                    .shard_mut(endpoint, shard_index)
                    .pending_restore_request
                    .take()
                    .is_some()
                {
                    self.record_restore_failure(endpoint, shard_index, &error)
                        .await;
                } else {
                    self.lost(endpoint, shard_index, &error);
                }
            }
        }
    }

    /// Classifies one frame, queues its market data, and asks for a reconnect when the venue says so.
    fn handle_frame(
        &mut self,
        endpoint: BinanceEndpoint,
        shard_index: usize,
        received: ReceivedMessage,
    ) -> FrameOutcome {
        let ReceivedMessage {
            message,
            kernel_receive_wall_time_nanoseconds,
            kernel_receive_time_nanoseconds,
            user_space_receive_time_nanoseconds,
            decode_start_time_nanoseconds,
            tls_decoded_time_nanoseconds,
        } = received;
        let latency_metric = LatencyMetric {
            kernel_receive_wall_time_nanoseconds,
            kernel_receive_time_nanoseconds,
            user_space_receive_time_nanoseconds,
            decode_start_time_nanoseconds,
            tls_decoded_time_nanoseconds,
            parsed_time_nanoseconds: tls_decoded_time_nanoseconds,
            write_time_nanoseconds: tls_decoded_time_nanoseconds,
        };
        match message {
            Message::Text(text) => match classify_text_frame(&text) {
                Ok(TextFrame::Response(response)) => return FrameOutcome::Response(response),
                Ok(TextFrame::ServerShutdown) => {
                    warn!("{endpoint} asked to reconnect: server shutdown");
                    return FrameOutcome::Reconnect;
                }
                Ok(TextFrame::Event { stream, data }) => {
                    for topic in json_topics(&self.endpoint_set, endpoint, shard_index, &stream) {
                        match event_to_market_data(*topic, &data, latency_metric) {
                            Ok(Some(mut market_data)) => {
                                let parse_time = self.clock.monotonic_now();
                                market_data.record_parsed_time(parse_time);
                                self.pending.push_back(market_data);
                            }
                            Ok(None) => {
                                debug!("skipping a fill that is not a market trade: {text}")
                            }
                            Err(error) => {
                                warn!("failed to parse {stream} from {endpoint}: {error:#}: {text}")
                            }
                        }
                    }
                }
                Ok(TextFrame::Kline { stream, data }) => {
                    for topic in json_topics(&self.endpoint_set, endpoint, shard_index, &stream) {
                        if let Some(mut market_data) =
                            kline_event_to_market_data(*topic, &data, latency_metric)
                        {
                            let parse_time = self.clock.monotonic_now();
                            market_data.record_parsed_time(parse_time);
                            self.pending.push_back(market_data);
                        }
                    }
                }
                Ok(TextFrame::Depth { stream, data }) => {
                    for topic in json_topics(&self.endpoint_set, endpoint, shard_index, &stream) {
                        let mut order_book =
                            depth_event_to_order_book(*topic, &data, latency_metric);
                        let parse_time = self.clock.monotonic_now();
                        order_book.latency_metric.record_parsed(parse_time);
                        self.pending.push_back(MarketData::OrderBook(order_book));
                    }
                }
                Err(error) => {
                    error!("unexpected text from {endpoint}: {error:#}: {text}");
                    panic!("unexpected text from {endpoint}: {error:#}");
                }
            },
            Message::Binary(frame) => {
                self.handle_sbe_frame(endpoint, shard_index, latency_metric, &frame)
            }
            other => debug!("ignoring {other:?} from {endpoint}"),
        }
        FrameOutcome::None
    }

    fn handle_sbe_frame(
        &mut self,
        endpoint: BinanceEndpoint,
        shard_index: usize,
        latency_metric: LatencyMetric,
        frame: &[u8],
    ) {
        match sbe::decode(frame) {
            Ok(SbeFrame::BestBidAsk(best_bid_ask)) => {
                let Some(topic) = sbe_topics(
                    &self.endpoint_set,
                    endpoint,
                    shard_index,
                    best_bid_ask.symbol,
                    SBE_BEST_BID_ASK_CHANNEL,
                )
                .first() else {
                    return;
                };
                let mut market_data = MarketData::Bbo(Bbo {
                    instrument: topic.instrument,
                    exchange_time_nanoseconds: Some(best_bid_ask.event_time_nanoseconds),
                    latency_metric,
                    ask_price: best_bid_ask.ask_price,
                    ask_size: best_bid_ask.ask_size,
                    bid_price: best_bid_ask.bid_price,
                    bid_size: best_bid_ask.bid_size,
                    sequence: best_bid_ask.update_id,
                });
                let parse_time = self.clock.monotonic_now();
                market_data.record_parsed_time(parse_time);
                self.pending.push_back(market_data);
            }
            Ok(SbeFrame::Trades(trades)) => {
                let topics = sbe_topics(
                    &self.endpoint_set,
                    endpoint,
                    shard_index,
                    trades.symbol,
                    TRADE_CHANNEL,
                );
                let Some(first_topic) = topics.first() else {
                    return;
                };
                let instrument = first_topic.instrument;
                let wants_trades = topics
                    .iter()
                    .any(|topic| topic.market_data_type == MarketDataType::Trade);
                let wants_aggregate = topics
                    .iter()
                    .any(|topic| topic.market_data_type == MarketDataType::AggregateTrade);
                let exchange_time_nanoseconds_option = Some(trades.transaction_time_nanoseconds);
                let pending_start = self.pending.len();
                let mut average = VolumeWeightedAveragePrice::default();
                let mut aggregate_side_option = None;
                let mut last_trade_id_option = None;
                let mut aggregate_error_option: Option<Error> = None;

                for trade_result in trades.trades() {
                    match trade_result {
                        Ok(trade) => {
                            let side = taker_side(trade.buyer_is_maker);
                            if wants_trades {
                                self.pending.push_back(MarketData::Trade(Trade {
                                    instrument,
                                    exchange_time_nanoseconds: exchange_time_nanoseconds_option,
                                    latency_metric,
                                    price: trade.price,
                                    size: trade.size,
                                    taker_side: side,
                                    sequence: trade.id,
                                }));
                            }
                            if wants_aggregate && aggregate_error_option.is_none() {
                                if aggregate_side_option
                                    .replace(side)
                                    .is_some_and(|first_side| first_side != side)
                                {
                                    aggregate_error_option =
                                        Some(anyhow!("fills of both taker sides in one frame"));
                                } else if let Err(error) = average.add(trade.price, trade.size) {
                                    aggregate_error_option = Some(error);
                                } else {
                                    last_trade_id_option = Some(trade.id);
                                }
                            }
                        }
                        Err(error) => {
                            if wants_trades {
                                let symbol = trades.symbol;
                                warn!("dropping a {symbol} trade from {endpoint}: {error:#}");
                            }
                            if wants_aggregate && aggregate_error_option.is_none() {
                                aggregate_error_option = Some(error);
                            }
                        }
                    }
                }
                if wants_aggregate {
                    let aggregate_result = match aggregate_error_option {
                        Some(error) => Err(error),
                        None => build_aggregate_trade(
                            instrument,
                            trades.transaction_time_nanoseconds,
                            latency_metric,
                            &average,
                            aggregate_side_option,
                            last_trade_id_option,
                        ),
                    };
                    match aggregate_result {
                        Ok(trade) => self.pending.push_back(MarketData::AggregateTrade(trade)),
                        Err(error) => {
                            let symbol = trades.symbol;
                            warn!("dropping a {symbol} aggregate trade from {endpoint}: {error:#}");
                        }
                    }
                }
                if self.pending.len() > pending_start {
                    let parse_time = self.clock.monotonic_now();
                    for market_data in self.pending.iter_mut().skip(pending_start) {
                        market_data.record_parsed_time(parse_time);
                    }
                }
            }
            Ok(SbeFrame::DepthDiff(diff)) => {
                let Some(topic) = sbe_topics(
                    &self.endpoint_set,
                    endpoint,
                    shard_index,
                    diff.symbol,
                    SBE_DEPTH_CHANNEL,
                )
                .first() else {
                    return;
                };
                let instrument = topic.instrument;
                let mut latency_metric = latency_metric;
                latency_metric.record_parsed(self.clock.monotonic_now());
                self.apply_spot_depth_diff(endpoint, instrument, &diff, latency_metric);
            }
            Ok(SbeFrame::Other { template_id }) => {
                debug!("ignoring SBE template {template_id} from {endpoint}");
            }
            Err(error) => {
                let frame_hex = hex::encode(frame);
                warn!("failed to decode SBE from {endpoint}: {error:#}: {frame_hex}");
            }
        }
    }
}

/// Fetches one snapshot, retrying failures until it succeeds; the connector only sees successes.
async fn fetch_snapshot_until_success<SnapshotsSource, Alerter>(
    source: SnapshotsSource,
    alert: Alerter,
    sender: UnboundedSender<SnapshotResult>,
    instrument: Instrument,
    generation: u64,
    kind: SnapshotKind,
    delay: Duration,
) where
    SnapshotsSource: DepthSnapshotSource,
    Alerter: SendAlert + Send,
{
    sleep(delay).await;
    let mut failures = 0;
    loop {
        match source.fetch(instrument).await {
            Ok(snapshot) => {
                let _ = sender.send((instrument, generation, kind, snapshot));
                return;
            }
            Err(error) => {
                failures += 1;
                let delay = retry_delay(failures);
                warn!(
                    "cannot fetch the {instrument} spot order book snapshot: {error:#}; retrying in {delay:?}"
                );
                if let Some((title, body)) = repeated_failure_alert(
                    &format!("Fetch Binance Spot Depth for {instrument}"),
                    failures,
                    &format!("{error:#}"),
                ) {
                    alert.send_alert(&title, &body).await;
                }
                sleep(delay).await;
            }
        }
    }
}

fn shard_connected<WebSocket: WebSocketClient>(
    shard_option: &Option<&mut EndpointState<WebSocket>>,
) -> bool {
    shard_option
        .as_ref()
        .is_some_and(|state| state.connection.is_connected())
}

async fn next_optional_shard<WebSocket: WebSocketClient>(
    shard_option: &mut Option<&mut EndpointState<WebSocket>>,
    clock: &impl Clock,
) -> Result<ReceivedMessage> {
    shard_option
        .as_mut()
        .expect("guarded by shard_connected")
        .connection
        .next_message(clock)
        .await
}

fn min_instant(left: Option<Instant>, right: Option<Instant>) -> Option<Instant> {
    match (left, right) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

fn is_spot_order_book(topic: &Topic) -> bool {
    topic.instrument.underlying_type == UnderlyingType::Spot
        && topic.market_data_type == MarketDataType::OrderBook
}

fn depth_update_from_sbe(
    diff: &SbeDepthDiff<'_>,
    latency_metric: LatencyMetric,
) -> Result<OrderBookUpdate> {
    Ok(OrderBookUpdate {
        first_sequence: diff.first_update_id,
        last_sequence: diff.last_update_id,
        exchange_time_nanoseconds: Some(diff.event_time_nanoseconds),
        latency_metric,
        bids: sbe_price_levels(diff.bids())?,
        asks: sbe_price_levels(diff.asks())?,
    })
}

/// Every level of one side of an SBE diff, which is `None` if any of them fails to decode.
fn sbe_price_levels(
    levels: impl Iterator<Item = Result<(FixedDecimal, FixedDecimal)>>,
) -> Result<Vec<PriceLevel>> {
    levels
        .map(|level_result| level_result.map(PriceLevel::from))
        .collect()
}

/// The subscribed topics of a JSON event; none if nothing subscribes, and a free function for the
/// same reason as `sbe_topics`.
fn json_topics<'a, WebSocket: WebSocketClient>(
    endpoint_set: &'a BinanceEndpointSet<WebSocket>,
    endpoint: BinanceEndpoint,
    shard_index: usize,
    stream: &str,
) -> &'a [Topic] {
    let Some(topics) = endpoint_set.topics_for_shard_key(endpoint, shard_index, stream) else {
        debug!("dropping {stream} from {endpoint}: not subscribed");
        return &[];
    };
    topics
}

fn sbe_topics<'a, WebSocket: WebSocketClient>(
    endpoint_set: &'a BinanceEndpointSet<WebSocket>,
    endpoint: BinanceEndpoint,
    shard_index: usize,
    symbol: &str,
    channel: &str,
) -> &'a [Topic] {
    let mut buffer = [0; STREAM_NAME_CAPACITY];
    let topics_option = sbe_stream_name(symbol, channel, &mut buffer)
        .and_then(|stream| endpoint_set.topics_for_shard_key(endpoint, shard_index, stream));
    let Some(topics) = topics_option else {
        debug!("dropping {symbol}@{channel} from {endpoint}: not subscribed");
        return &[];
    };
    topics
}

fn build_aggregate_trade(
    instrument: Instrument,
    transaction_time_nanoseconds: NonZeroU64,
    latency_metric: LatencyMetric,
    average: &VolumeWeightedAveragePrice,
    taker_side_option: Option<Side>,
    last_trade_id_option: Option<u64>,
) -> Result<Trade> {
    Ok(Trade {
        instrument,
        exchange_time_nanoseconds: Some(transaction_time_nanoseconds),
        latency_metric,
        price: average.price().context("no fill of nonzero size")?,
        size: average.size(),
        taker_side: taker_side_option.context("no fills")?,
        sequence: last_trade_id_option.context("no fills")?,
    })
}

fn log_stray_response(endpoint: BinanceEndpoint, response: &Response) {
    let request_id = &response.id;
    match &response.error {
        Some(error) => warn!("{endpoint} reported {error} for request {request_id:?}"),
        None => debug!("late answer from {endpoint} to request {request_id:?}"),
    }
}

/// Doubles from `FIRST_RETRY_DELAY` with each failure in a row, up to `MAX_RETRY_DELAY`.
fn retry_delay(failures: u32) -> Duration {
    layline::backoff::exponential_backoff(failures, FIRST_RETRY_DELAY, MAX_RETRY_DELAY)
}

fn group_streams_by_endpoint(topics: &HashSet<Topic>) -> BTreeMap<BinanceEndpoint, TopicsByKey> {
    let mut groups: BTreeMap<BinanceEndpoint, TopicsByKey> = BTreeMap::new();
    for topic in topics {
        let (endpoint, stream) = route(topic);
        groups
            .entry(endpoint)
            .or_default()
            .entry(stream)
            .or_default()
            .push(*topic);
    }
    groups
}

/// `SpotSbe [btcusdt@bestBidAsk], FuturesPublic [btcusdt@bookTicker]`: endpoints tell spot and perpetual apart.
fn describe_streams(streams_by_endpoint: &BTreeMap<BinanceEndpoint, TopicsByKey>) -> String {
    streams_by_endpoint
        .iter()
        .map(|(endpoint, streams)| {
            let mut names: Vec<&str> = streams.keys().map(String::as_str).collect();
            names.sort_unstable();
            let joined_names = names.join(", ");
            format!("{endpoint} [{joined_names}]")
        })
        .collect::<Vec<_>>()
        .join(", ")
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, VecDeque};
    use std::future::Future;
    use std::sync::{Arc, Mutex};

    use serde_json::{Value, json};
    use strum::IntoEnumIterator;
    use tokio::time::timeout;
    use tokio_tungstenite::tungstenite::protocol::CloseFrame;
    use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
    use tokio_tungstenite::tungstenite::{Bytes, Utf8Bytes};

    use super::*;
    use crate::alert::FAILURES_BEFORE_ALERT;
    use crate::alert::tests::{RecordingAlert, expect_alert_and_panic};
    use crate::exchanges::tests::test_connector_context;
    use crate::exit_reason::ExitReason;
    use crate::gnosis_client::tests::MockGnosisSource;
    use crate::utils::tests::MockClock;
    use layline::gnosis::{Gnosis, GnosisId};
    use layline::testing::{test_instrument, test_topic};
    use layline::types::{
        Bbo, Currency, Exchange, LatencyMetric, MarketDataType, OrderBook, PriceLevel, Side,
        UnderlyingType,
    };
    use layline::websocket::testing::{
        MockVenue, MockVenueConnection, MockWebSocketClient, Responder,
    };
    use sbe::tests::{EncodedTrade, encode_best_bid_ask, encode_depth_diff, encode_trades};

    const SBE_API_KEY: &str = "dummy-sbe-api-key";
    /// The SBE gnosis as Phanes sends it.
    const SBE_GNOSIS: &str = r#"{"api_key": "dummy-sbe-api-key"}"#;
    /// 2026-10-24 00:00:00 UTC.
    const NOW_NANOSECONDS: NonZeroU64 =
        NonZeroU64::new(1_792_800_000_000_000_000).expect("not zero");
    const MILLISECOND: Duration = Duration::from_millis(1);

    fn fixed(text: &str) -> FixedDecimal {
        text.parse().expect("valid test fixed decimal")
    }

    type TestConnector = BinanceConnector<
        MockWebSocketClient,
        MockGnosisSource,
        RecordingAlert,
        MockClock,
        MockDepthSnapshots,
    >;

    #[derive(Clone, Default)]
    struct MockDepthSnapshots {
        responses: Arc<Mutex<VecDeque<Result<OrderBookSnapshot>>>>,
        requested: Arc<Mutex<Vec<Instrument>>>,
    }

    impl MockDepthSnapshots {
        fn push(&self, snapshot_result: Result<OrderBookSnapshot>) {
            self.responses
                .lock()
                .expect("the mock snapshot queue is not poisoned")
                .push_back(snapshot_result);
        }

        fn requested(&self) -> Vec<Instrument> {
            self.requested
                .lock()
                .expect("the mock request list is not poisoned")
                .clone()
        }
    }

    impl DepthSnapshotSource for MockDepthSnapshots {
        fn fetch(
            &self,
            instrument: Instrument,
        ) -> impl Future<Output = Result<OrderBookSnapshot>> + Send {
            self.requested
                .lock()
                .expect("the mock request list is not poisoned")
                .push(instrument);
            let snapshot_result = self
                .responses
                .lock()
                .expect("the mock snapshot queue is not poisoned")
                .pop_front()
                .unwrap_or_else(|| Err(anyhow!("no mock snapshot")));
            async move { snapshot_result }
        }
    }

    /// The connector wired to a mock venue per endpoint that acknowledges every request, a mock Phanes
    /// granting the SBE key, a recording phone and a mock clock. Tests run on paused tokio time.
    struct BinanceFixture {
        demo: bool,
        connector: TestConnector,
        venues: HashMap<BinanceEndpoint, MockVenue>,
        alert: RecordingAlert,
        snapshots: MockDepthSnapshots,
    }

    impl BinanceFixture {
        fn new(demo: bool) -> Self {
            let venues: HashMap<BinanceEndpoint, MockVenue> = BinanceEndpoint::iter()
                .map(|endpoint| {
                    let venue = MockVenue::new();
                    venue.respond_with(answer(json!(null)));
                    (endpoint, venue)
                })
                .collect();
            let key_source = MockGnosisSource {
                grants: HashMap::from([(sbe_gnosis_id(demo), SBE_GNOSIS.to_owned())]),
                ..MockGnosisSource::default()
            };
            let alert = RecordingAlert::default();
            let snapshots = MockDepthSnapshots::default();
            let clock = MockClock::new(NOW_NANOSECONDS);
            let time_source = clock.clone();
            let closure_venues = venues.clone();
            let connector = BinanceConnector::new(
                demo,
                move |endpoint| closure_venues[&endpoint].client(clock.clone()),
                key_source,
                alert.clone(),
                time_source,
                snapshots.clone(),
                Handle::current(),
            );
            Self {
                demo,
                connector,
                venues,
                alert,
                snapshots,
            }
        }

        async fn subscribe(&mut self, topics: &[Topic]) {
            self.connector
                .subscribe(&topics.iter().copied().collect())
                .await
                .expect("subscribe is expected to not fail");
        }

        async fn unsubscribe(&mut self, topics: &[Topic]) {
            self.connector
                .unsubscribe(&topics.iter().copied().collect())
                .await
                .expect("unsubscribe is expected to not fail");
        }

        fn venue(&self, endpoint: BinanceEndpoint) -> &MockVenue {
            &self.venues[&endpoint]
        }

        /// The oldest new connection to `endpoint`, checked to be of this environment and to carry `api_key_option`.
        fn expect_connection(
            &self,
            endpoint: BinanceEndpoint,
            api_key_option: Option<&str>,
        ) -> MockVenueConnection {
            let connection = self.venue(endpoint).expect_connection();
            assert_eq!(endpoint.url(self.demo), connection.url);
            assert_eq!(api_key_option, connection.header.as_deref());
            connection
        }

        fn expect_no_new_connection(&self) {
            for venue in self.venues.values() {
                venue.expect_no_connection();
            }
        }

        fn expect_connected_endpoints(&self, endpoints: &[BinanceEndpoint]) {
            let connected: HashSet<BinanceEndpoint> = BinanceEndpoint::iter()
                .filter(|endpoint| self.connector.endpoint_set.is_connected(*endpoint))
                .collect();
            assert_eq!(endpoints.iter().copied().collect::<HashSet<_>>(), connected);
        }

        /// The oldest new spot connection, which always carries the SBE key.
        fn expect_spot(&self) -> MockVenueConnection {
            self.expect_connection(BinanceEndpoint::SpotSbe, Some(SBE_API_KEY))
        }

        fn expect_futures(&self) -> MockVenueConnection {
            self.expect_connection(BinanceEndpoint::FuturesPublic, None)
        }

        fn expect_futures_market(&self) -> MockVenueConnection {
            self.expect_connection(BinanceEndpoint::FuturesMarket, None)
        }

        fn expect_phanes_asked_for(&self, gnosis_ids: &[GnosisId]) {
            let requested = self.connector.key_source.requested_gnosis_ids.borrow();
            assert_eq!(gnosis_ids, requested.as_slice());
        }

        /// Drives the connector for `duration` of tokio time and returns the data it produced.
        async fn run_for(&mut self, duration: Duration) -> Vec<MarketData> {
            let mut produced = Vec::new();
            let _ = timeout(duration, async {
                loop {
                    produced.push(self.connector.next_event().await);
                }
            })
            .await;
            produced
        }
    }

    /// Answers every request carrying an id with `result_value`, as Binance does with `null` on success.
    fn answer(result_value: Value) -> Responder {
        Arc::new(move |message: &Message| {
            let request: Value = serde_json::from_str(message.to_text().ok()?).ok()?;
            let reply = json!({"result": result_value, "id": request.get("id")?});
            Some(Message::text(reply.to_string()))
        })
    }

    fn refuse_requests() -> Responder {
        Arc::new(|message: &Message| {
            let request: Value = serde_json::from_str(message.to_text().ok()?).ok()?;
            let reply =
                json!({"error": {"code": 2, "msg": "Invalid request"}, "id": request.get("id")?});
            Some(Message::text(reply.to_string()))
        })
    }

    /// The next frame the venue received, expected to be `method` with exactly `streams`.
    fn expect_request(connection: &mut MockVenueConnection, method: &str, streams: &[&str]) {
        let frame = connection.expect_received();
        let request: Value =
            serde_json::from_str(frame.to_text().expect("a text request")).expect("a JSON request");
        assert_eq!(method, request["method"], "{request}");
        let mut params: Vec<&str> = request["params"]
            .as_array()
            .expect("params is an array")
            .iter()
            .map(|param| param.as_str().expect("stream names are strings"))
            .collect();
        params.sort_unstable();
        let mut expected = streams.to_vec();
        expected.sort_unstable();
        assert_eq!(expected, params);
    }

    fn sbe_gnosis_id(demo: bool) -> GnosisId {
        BinanceSbeApiKey::gnosis_id(demo)
    }

    fn topic(
        base: Currency,
        underlying_type: UnderlyingType,
        market_data_type: MarketDataType,
    ) -> Topic {
        test_topic(
            test_instrument(Exchange::Binance, base, Currency::Usdt, underlying_type),
            market_data_type,
        )
    }

    fn spot_bbo() -> Topic {
        topic(Currency::Btc, UnderlyingType::Spot, MarketDataType::Bbo)
    }

    fn spot_trade() -> Topic {
        topic(Currency::Btc, UnderlyingType::Spot, MarketDataType::Trade)
    }

    fn spot_aggregate_trade() -> Topic {
        topic(
            Currency::Btc,
            UnderlyingType::Spot,
            MarketDataType::AggregateTrade,
        )
    }

    fn perpetual_bbo() -> Topic {
        topic(
            Currency::Btc,
            UnderlyingType::Perpetual,
            MarketDataType::Bbo,
        )
    }

    fn perpetual_trade() -> Topic {
        topic(
            Currency::Btc,
            UnderlyingType::Perpetual,
            MarketDataType::Trade,
        )
    }

    fn perpetual_aggregate_trade() -> Topic {
        topic(
            Currency::Btc,
            UnderlyingType::Perpetual,
            MarketDataType::AggregateTrade,
        )
    }

    fn ether_perpetual_bbo() -> Topic {
        topic(
            Currency::Eth,
            UnderlyingType::Perpetual,
            MarketDataType::Bbo,
        )
    }

    fn spot_order_book() -> Topic {
        topic(
            Currency::Btc,
            UnderlyingType::Spot,
            MarketDataType::OrderBook,
        )
    }

    fn perpetual_order_book() -> Topic {
        topic(
            Currency::Btc,
            UnderlyingType::Perpetual,
            MarketDataType::OrderBook,
        )
    }

    fn normal_close() -> Message {
        Message::Close(Some(CloseFrame {
            code: CloseCode::Normal,
            reason: Utf8Bytes::from_static(""),
        }))
    }

    /// A futures `bookTicker` event as Binance sends it.
    fn book_ticker(stream: &str, update_id: u64) -> Message {
        let event = json!({"stream": stream, "data": {"e": "bookTicker", "u": update_id, "s": "BTCUSDT",
            "b": "80570.70", "B": "2.6914", "a": "80570.80", "A": "187.5753", "T": 1_792_881_786_559_u64}});
        Message::text(event.to_string())
    }

    /// A futures partial-depth event with two bids and one ask.
    fn depth_event(stream: &str, update_id: u64) -> Message {
        let event = json!({"stream": stream, "data": {"e": "depthUpdate", "E": 1_792_881_786_571_u64,
            "T": 1_792_881_786_559_u64, "s": "BTCUSDT", "U": 1, "u": update_id, "pu": 0,
            "b": [["80570.70", "2.6914"], ["80570.60", "1"]],
            "a": [["80570.80", "1.5"]]}});
        Message::text(event.to_string())
    }

    fn depth_snapshot(sequence: u64) -> OrderBookSnapshot {
        OrderBookSnapshot {
            sequence,
            exchange_time_nanoseconds: None,
            latency_metric: LatencyMetric::new_with_wall_time(NOW_NANOSECONDS, NOW_NANOSECONDS),
            bids: vec![
                PriceLevel {
                    price: fixed("100"),
                    size: fixed("1"),
                },
                PriceLevel {
                    price: fixed("99"),
                    size: fixed("1"),
                },
            ],
            asks: vec![PriceLevel {
                price: fixed("101"),
                size: fixed("1"),
            }],
        }
    }

    fn depth_diff(first_update_id: i64, last_update_id: i64) -> Message {
        Message::binary(encode_depth_diff(
            "BTCUSDT",
            1_792_881_786_559_123,
            first_update_id,
            last_update_id,
            &[(10_000_000_000, 0), (9_900_000_000, 500_000_000)],
            &[],
        ))
    }

    fn topics_of(produced: &[MarketData]) -> Vec<Topic> {
        produced.iter().map(MarketData::topic).collect()
    }

    fn expect_bbo(market_data: &MarketData) -> Bbo {
        match market_data {
            MarketData::Bbo(bbo) => *bbo,
            other => panic!("a BBO is expected, got {other:?}"),
        }
    }

    fn expect_trade(market_data: &MarketData) -> Trade {
        match market_data {
            MarketData::Trade(trade) => *trade,
            other => panic!("a trade is expected, got {other:?}"),
        }
    }

    fn expect_aggregate_trade(market_data: &MarketData) -> Trade {
        match market_data {
            MarketData::AggregateTrade(trade) => *trade,
            other => panic!("an aggregate trade is expected, got {other:?}"),
        }
    }

    fn expect_order_book(market_data: &MarketData) -> OrderBook {
        match market_data {
            MarketData::OrderBook(order_book) => *order_book,
            other => panic!("an order book is expected, got {other:?}"),
        }
    }

    /// A fill of an SBE trades frame, with Binance's `-8` exponents.
    fn sbe_fill(id: i64, price: i64, size: i64, buyer_is_maker: bool) -> EncodedTrade {
        const MANTISSA_PER_UNIT: i64 = 100_000_000;
        EncodedTrade {
            id,
            price_mantissa: price * MANTISSA_PER_UNIT,
            size_mantissa: size * MANTISSA_PER_UNIT,
            buyer_is_maker,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn spot_goes_to_sbe_with_the_key_and_perpetuals_to_json_without() {
        for demo in [false, true] {
            let mut fixture = BinanceFixture::new(demo);
            fixture
                .subscribe(&[
                    spot_bbo(),
                    spot_trade(),
                    perpetual_bbo(),
                    ether_perpetual_bbo(),
                ])
                .await;
            let mut spot = fixture.expect_spot();
            expect_request(
                &mut spot,
                SUBSCRIBE,
                &["btcusdt@bestBidAsk", "btcusdt@trade"],
            );
            let mut futures = fixture.expect_futures();
            expect_request(
                &mut futures,
                SUBSCRIBE,
                &["btcusdt@bookTicker", "ethusdt@bookTicker"],
            );
            fixture.expect_no_new_connection();
            fixture.expect_phanes_asked_for(&[sbe_gnosis_id(demo)]);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn perpetual_topics_never_ask_phanes() {
        let mut fixture = BinanceFixture::new(false);
        fixture
            .subscribe(&[perpetual_bbo(), perpetual_trade()])
            .await;
        fixture.expect_futures();
        fixture.expect_phanes_asked_for(&[]);
    }

    #[tokio::test(start_paused = true)]
    async fn topics_of_one_endpoint_share_a_connection() {
        let mut fixture = BinanceFixture::new(false);
        fixture.subscribe(&[perpetual_bbo()]).await;
        let mut connection = fixture.expect_futures();
        expect_request(&mut connection, SUBSCRIBE, &["btcusdt@bookTicker"]);

        fixture.subscribe(&[perpetual_bbo()]).await;
        connection.expect_nothing_received();
        fixture
            .subscribe(&[perpetual_bbo(), perpetual_trade()])
            .await;
        expect_request(&mut connection, SUBSCRIBE, &["btcusdt@trade"]);
        fixture.expect_no_new_connection();
        fixture.expect_connected_endpoints(&[BinanceEndpoint::FuturesPublic]);
    }

    #[tokio::test(start_paused = true)]
    async fn perpetual_order_book_uses_the_partial_depth_stream() {
        let mut fixture = BinanceFixture::new(false);
        fixture.subscribe(&[perpetual_order_book()]).await;
        let mut connection = fixture.expect_futures();
        expect_request(&mut connection, SUBSCRIBE, &["btcusdt@depth10@100ms"]);
        fixture.expect_phanes_asked_for(&[]);
    }

    #[tokio::test(start_paused = true)]
    async fn spot_snapshot_waits_for_the_first_depth_diff() {
        let mut fixture = BinanceFixture::new(false);
        fixture.snapshots.push(Ok(depth_snapshot(1)));
        fixture.subscribe(&[spot_order_book()]).await;
        let mut spot = fixture.expect_spot();
        expect_request(&mut spot, SUBSCRIBE, &["btcusdt@depth"]);

        assert!(fixture.run_for(MILLISECOND).await.is_empty());
        assert!(fixture.snapshots.requested().is_empty());

        spot.send(depth_diff(1, 2));
        let produced = fixture.run_for(MILLISECOND).await;
        assert_eq!(vec![spot_order_book()], topics_of(&produced));
        assert_eq!(
            vec![spot_order_book().instrument],
            fixture.snapshots.requested()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn spot_order_book_uses_sbe_depth_and_an_initial_snapshot() {
        let mut fixture = BinanceFixture::new(false);
        fixture.snapshots.push(Ok(depth_snapshot(1)));
        fixture.subscribe(&[spot_order_book()]).await;
        let mut spot = fixture.expect_spot();
        expect_request(&mut spot, SUBSCRIBE, &["btcusdt@depth"]);
        spot.send(depth_diff(1, 2));

        let produced = fixture.run_for(MILLISECOND).await;
        assert_eq!(vec![spot_order_book()], topics_of(&produced));
        let order_book = expect_order_book(&produced[0]);
        assert_eq!(1, order_book.bids().len());
        assert_eq!(1, order_book.asks().len());
        assert_eq!(2, order_book.sequence);
        assert_eq!(
            vec![spot_order_book().instrument],
            fixture.snapshots.requested()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_spot_depth_diff_updates_the_local_book() {
        let mut fixture = BinanceFixture::new(false);
        fixture.snapshots.push(Ok(depth_snapshot(1)));
        fixture.subscribe(&[spot_order_book()]).await;
        let mut spot = fixture.expect_spot();
        expect_request(&mut spot, SUBSCRIBE, &["btcusdt@depth"]);
        spot.send(depth_diff(1, 1));
        fixture.run_for(MILLISECOND).await;

        spot.send(depth_diff(2, 2));
        let produced = fixture.run_for(MILLISECOND).await;
        let order_book = expect_order_book(&produced[0]);
        assert_eq!(1, order_book.bids().len());
        assert_eq!(fixed("99"), order_book.bids()[0].price);
        assert_eq!(2, order_book.sequence);
        assert_eq!(
            Some(NonZeroU64::new(1_792_881_786_559_123_000).expect("the timestamp is not zero")),
            order_book.exchange_time_nanoseconds
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_spot_snapshot_is_retried() {
        let mut fixture = BinanceFixture::new(false);
        fixture.snapshots.push(Err(anyhow!("temporary failure")));
        fixture.subscribe(&[spot_order_book()]).await;
        let mut spot = fixture.expect_spot();
        expect_request(&mut spot, SUBSCRIBE, &["btcusdt@depth"]);
        spot.send(depth_diff(1, 1));
        assert!(fixture.run_for(MILLISECOND).await.is_empty());

        fixture.snapshots.push(Ok(depth_snapshot(1)));
        let produced = fixture.run_for(FIRST_RETRY_DELAY + MILLISECOND).await;
        assert_eq!(vec![spot_order_book()], topics_of(&produced));
        assert_eq!(2, fixture.snapshots.requested().len());
    }

    #[tokio::test(start_paused = true)]
    async fn stale_spot_snapshots_are_replaced_and_alert_after_repeated_failures() {
        let mut fixture = BinanceFixture::new(false);
        fixture.snapshots.push(Ok(depth_snapshot(1)));
        fixture.subscribe(&[spot_order_book()]).await;
        let mut spot = fixture.expect_spot();
        expect_request(&mut spot, SUBSCRIBE, &["btcusdt@depth"]);
        spot.send(depth_diff(1, 1));
        fixture.run_for(MILLISECOND).await;

        spot.send(depth_diff(10, 10));
        for _ in 0..FAILURES_BEFORE_ALERT {
            fixture.snapshots.push(Ok(depth_snapshot(5)));
        }
        fixture.snapshots.push(Ok(depth_snapshot(10)));
        // The five stale snapshots back off for 1 + 2 + 4 + 8 + 16 seconds. Keep the mock
        // connection alive past `HEARTBEAT.dead_after_silence` (30 s) so it does not reconnect.
        assert!(fixture.run_for(Duration::from_secs(20)).await.is_empty());
        spot.send(Message::Pong(Bytes::new()));
        let produced = fixture.run_for(Duration::from_secs(11) + MILLISECOND).await;

        let order_book = expect_order_book(&produced[0]);
        assert_eq!(2, order_book.bids().len());
        assert_eq!(10, order_book.sequence);
        assert_eq!(
            1 + usize::try_from(FAILURES_BEFORE_ALERT).expect("the count fits usize") + 1,
            fixture.snapshots.requested().len()
        );
        let alerts = fixture.alert.alerts();
        assert_eq!(1, alerts.len(), "{alerts:?}");
        assert!(
            alerts[0].contains("Cannot Sync Binance Spot Depth"),
            "{alerts:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn crossed_spot_book_resyncs_and_periodic_reconciliation_heals_drift() {
        let mut fixture = BinanceFixture::new(false);
        fixture.snapshots.push(Ok(depth_snapshot(1)));
        fixture.subscribe(&[spot_order_book()]).await;
        let mut spot = fixture.expect_spot();
        expect_request(&mut spot, SUBSCRIBE, &["btcusdt@depth"]);
        spot.send(depth_diff(1, 1));
        fixture.run_for(MILLISECOND).await;

        // Cross the book (bid 102 >= ask 101) -> triggers immediate resync.
        spot.send(Message::binary(encode_depth_diff(
            "BTCUSDT",
            1_792_881_786_559_123,
            2,
            2,
            &[(10_200_000_000, 100_000_000)],
            &[],
        )));
        fixture.snapshots.push(Ok(depth_snapshot(3)));
        spot.send(depth_diff(3, 3));
        let produced = fixture.run_for(Duration::from_millis(200)).await;
        assert_eq!(3, expect_order_book(&produced[0]).sequence);

        // Trigger periodic reconciliation immediately without idling the mock socket past 30 s.
        let mut drifted = depth_snapshot(4);
        drifted.asks[0].price = fixed("102");
        fixture.snapshots.push(Ok(drifted));
        fixture
            .connector
            .spot_books
            .get_mut(&spot_order_book().instrument)
            .expect("spot book exists")
            .next_reconcile_at = Instant::now();
        fixture.connector.arm_housekeeping_timer();
        spot.send(depth_diff(4, 4));
        let healed = fixture.run_for(Duration::from_millis(50)).await;
        assert!(
            healed
                .iter()
                .map(expect_order_book)
                .any(|book| book.asks()[0].price == fixed("102")),
            "expected reconciled ask 102 in {healed:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn futures_depth_event_becomes_an_order_book() {
        let mut fixture = BinanceFixture::new(false);
        fixture.subscribe(&[perpetual_order_book()]).await;
        let futures = fixture.expect_futures();
        futures.send(depth_event("btcusdt@depth10@100ms", 12));

        let produced = fixture.run_for(MILLISECOND).await;
        assert_eq!(vec![perpetual_order_book()], topics_of(&produced));
        let order_book = expect_order_book(&produced[0]);
        assert_eq!(2, order_book.bids().len());
        assert_eq!(1, order_book.asks().len());
        assert_eq!(fixed("80570.70"), order_book.bids()[0].price);
        assert_eq!(fixed("80570.80"), order_book.asks()[0].price);
        assert_eq!(12, order_book.sequence);
        assert_eq!(
            Some(NonZeroU64::new(1_792_881_786_559_000_000).expect("the timestamp is not zero")),
            order_book.exchange_time_nanoseconds
        );
    }

    #[tokio::test(start_paused = true)]
    async fn sbe_key_is_fetched_once_and_reused_on_reconnect() {
        for demo in [false, true] {
            let mut fixture = BinanceFixture::new(demo);
            fixture.subscribe(&[spot_trade()]).await;
            let mut connection = fixture.expect_spot();
            expect_request(&mut connection, SUBSCRIBE, &["btcusdt@trade"]);

            fixture.unsubscribe(&[spot_trade()]).await;
            assert_eq!(normal_close(), connection.expect_received());
            fixture.subscribe(&[spot_bbo()]).await;
            fixture.expect_spot();
            fixture.expect_phanes_asked_for(&[sbe_gnosis_id(demo)]);
            assert!(fixture.alert.alerts().is_empty());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn phanes_failure_alerts_and_panics() {
        let mut fixture = BinanceFixture::new(false);
        fixture.connector.key_source.offline = true;
        let topics = HashSet::from([spot_bbo()]);
        let alert = expect_alert_and_panic(
            fixture.connector.subscribe(&topics),
            &fixture.alert,
            ExitReason::GnosisUnavailable,
        )
        .await;
        assert!(alert.contains(&sbe_gnosis_id(false).to_string()), "{alert}");
        assert!(alert.contains("Phanes is unreachable"), "{alert}");
        fixture.expect_no_new_connection();
    }

    #[tokio::test(start_paused = true)]
    async fn unsubscribing_keeps_the_connection_until_its_last_stream() {
        let mut fixture = BinanceFixture::new(false);
        fixture
            .subscribe(&[perpetual_bbo(), perpetual_trade()])
            .await;
        let mut connection = fixture.expect_futures();
        expect_request(
            &mut connection,
            SUBSCRIBE,
            &["btcusdt@bookTicker", "btcusdt@trade"],
        );

        fixture.unsubscribe(&[perpetual_bbo()]).await;
        expect_request(&mut connection, UNSUBSCRIBE, &["btcusdt@bookTicker"]);
        fixture.unsubscribe(&[perpetual_bbo()]).await;
        connection.expect_nothing_received();
        let started = Instant::now();
        fixture.unsubscribe(&[perpetual_trade()]).await;
        assert_eq!(Duration::ZERO, started.elapsed(), "the venue answers Close");
        assert_eq!(normal_close(), connection.expect_received());
        fixture.expect_connected_endpoints(&[]);
    }

    #[tokio::test(start_paused = true)]
    async fn refused_connection_alerts_and_panics() {
        let mut fixture = BinanceFixture::new(false);
        fixture
            .venue(BinanceEndpoint::FuturesPublic)
            .refuse_connections();
        let topics = HashSet::from([spot_bbo(), perpetual_bbo()]);
        let alert = expect_alert_and_panic(
            fixture.connector.subscribe(&topics),
            &fixture.alert,
            ExitReason::ExchangeUnreachable,
        )
        .await;
        assert!(
            alert.starts_with("Market Data Provider Cannot Connect to Binance FuturesPublic"),
            "{alert}"
        );
        assert!(alert.contains("refused"), "{alert}");
    }

    #[tokio::test(start_paused = true)]
    async fn rejected_request_fails_and_rolls_back_the_batch() {
        let mut fixture = BinanceFixture::new(false);
        fixture.subscribe(&[perpetual_bbo()]).await;
        let mut futures = fixture.expect_futures();
        expect_request(&mut futures, SUBSCRIBE, &["btcusdt@bookTicker"]);
        fixture
            .venue(BinanceEndpoint::SpotSbe)
            .respond_with(refuse_requests());

        let error = fixture
            .connector
            .subscribe(&HashSet::from([spot_bbo(), ether_perpetual_bbo()]))
            .await
            .expect_err("a rejected request is expected to fail the batch");
        assert!(
            format!("{error:#}").contains("Invalid request"),
            "{error:#}"
        );
        let mut spot = fixture.expect_spot();
        expect_request(&mut spot, SUBSCRIBE, &["btcusdt@bestBidAsk"]);
        assert_eq!(normal_close(), spot.expect_received());
        fixture.expect_connected_endpoints(&[BinanceEndpoint::FuturesPublic]);
        futures.expect_nothing_received();
        assert!(
            fixture
                .connector
                .endpoint_state(BinanceEndpoint::SpotSbe)
                .restore_plan
                .is_none()
        );

        fixture
            .venue(BinanceEndpoint::SpotSbe)
            .respond_with(answer(json!(null)));
        fixture
            .venue(BinanceEndpoint::FuturesPublic)
            .respond_with(refuse_requests());
        fixture
            .connector
            .subscribe(&HashSet::from([spot_bbo(), ether_perpetual_bbo()]))
            .await
            .expect_err("a rejected request is expected to fail the batch");
        let mut spot = fixture.expect_spot();
        expect_request(&mut spot, SUBSCRIBE, &["btcusdt@bestBidAsk"]);
        expect_request(&mut futures, SUBSCRIBE, &["ethusdt@bookTicker"]);
        assert_eq!(normal_close(), spot.expect_received(), "rolled back");
        assert_eq!(normal_close(), futures.expect_received());
    }

    #[tokio::test(start_paused = true)]
    async fn unanswered_request_times_out() {
        let mut fixture = BinanceFixture::new(false);
        fixture
            .venue(BinanceEndpoint::FuturesPublic)
            .respond_with(Arc::new(|_: &Message| None));
        let started = Instant::now();
        let error = fixture
            .connector
            .subscribe(&HashSet::from([perpetual_bbo()]))
            .await
            .expect_err("an unanswered request is expected to fail");
        assert!(
            format!("{error:#}").contains("no answer to SUBSCRIBE"),
            "{error:#}"
        );
        assert!(started.elapsed() >= RESPONSE_TIMEOUT);
        fixture.expect_connected_endpoints(&[]);
    }

    #[tokio::test(start_paused = true)]
    async fn failed_unsubscribe_reconnects_with_the_remaining_streams() {
        let mut fixture = BinanceFixture::new(false);
        fixture
            .subscribe(&[perpetual_bbo(), ether_perpetual_bbo()])
            .await;
        let mut connection = fixture.expect_futures();
        expect_request(
            &mut connection,
            SUBSCRIBE,
            &["btcusdt@bookTicker", "ethusdt@bookTicker"],
        );
        fixture
            .venue(BinanceEndpoint::FuturesPublic)
            .respond_with(refuse_requests());
        fixture
            .connector
            .unsubscribe(&HashSet::from([ether_perpetual_bbo()]))
            .await
            .expect_err("a rejected unsubscribe is expected to fail");
        expect_request(&mut connection, UNSUBSCRIBE, &["ethusdt@bookTicker"]);
        assert_eq!(normal_close(), connection.expect_received());

        fixture
            .venue(BinanceEndpoint::FuturesPublic)
            .respond_with(answer(json!(null)));
        fixture.run_for(FIRST_RETRY_DELAY + MILLISECOND).await;
        let mut restored = fixture.expect_futures();
        expect_request(&mut restored, SUBSCRIBE, &["btcusdt@bookTicker"]);
    }

    #[tokio::test(start_paused = true)]
    async fn json_events_become_market_data_of_their_topic() {
        let mut fixture = BinanceFixture::new(false);
        fixture
            .subscribe(&[ether_perpetual_bbo(), perpetual_trade()])
            .await;
        let futures = fixture.expect_futures();
        futures.send(book_ticker("ethusdt@bookTicker", 7));
        futures.send(book_ticker("bnbusdt@bookTicker", 8));
        futures.send(Message::text(
            "{\"stream\":\"ethusdt@bookTicker\",\"data\":{}}",
        ));
        futures.send(Message::text("{\"result\":null,\"id\":99}"));
        futures.send(Message::text(
            "{\"error\":{\"code\":3,\"msg\":\"Invalid JSON\"}}",
        ));
        futures.send(Message::text(
            json!({"stream": "btcusdt@trade", "data": {"e": "trade", "T": 1_792_881_786_559_u64,
                "t": 9, "p": "80570.70", "q": "0.0015", "X": "MARKET", "m": false}})
            .to_string(),
        ));
        futures.send(Message::text(
            json!({"stream": "btcusdt@trade", "data": {"e": "trade", "T": 1_792_881_786_559_u64,
                "t": 10, "p": "80570.70", "q": "0.0015", "X": "ADL", "m": false}})
            .to_string(),
        ));

        let produced = fixture.run_for(MILLISECOND).await;
        assert_eq!(
            vec![ether_perpetual_bbo(), perpetual_trade()],
            topics_of(&produced)
        );
        let bbo = expect_bbo(&produced[0]);
        assert_eq!(7, bbo.sequence);
        assert_eq!(
            NOW_NANOSECONDS,
            bbo.latency_metric.kernel_receive_time_nanoseconds
        );
        assert_eq!(
            NonZeroU64::new(1_792_881_786_559_000_000),
            bbo.exchange_time_nanoseconds
        );
        let trade = expect_trade(&produced[1]);
        assert_eq!(Side::Buy, trade.taker_side);
        assert_eq!(fixed("80570.70"), trade.price);
        assert_eq!(9, trade.sequence);
    }

    #[tokio::test(start_paused = true)]
    async fn sbe_frames_become_bbo_and_one_trade_per_fill() {
        let mut fixture = BinanceFixture::new(true);
        fixture.subscribe(&[spot_bbo(), spot_trade()]).await;
        let connection = fixture.expect_spot();
        let fill = |id| EncodedTrade {
            id,
            price_mantissa: 8_058_630_000_000,
            size_mantissa: 150_000,
            buyer_is_maker: true,
        };
        connection.send(Message::binary(encode_best_bid_ask(
            "BTCUSDT",
            1_792_881_786_559_123,
            5,
        )));
        connection.send(Message::binary(encode_trades(
            "BTCUSDT",
            1_792_881_786_559_123,
            &[fill(1), fill(2)],
        )));
        connection.send(Message::binary(encode_trades("ETHUSDT", 1, &[fill(3)])));
        connection.send(Message::binary(encode_best_bid_ask("ETHUSDT", 1, 6)));
        connection.send(Message::binary(vec![1, 2, 3]));
        let mut other_template = encode_trades("BTCUSDT", 1, &[fill(4)]);
        other_template[2..4].copy_from_slice(&10002_u16.to_le_bytes());
        connection.send(Message::binary(other_template));
        connection.send(Message::binary(encode_trades("BTCUSDT", 1, &[fill(-1)])));

        let produced = fixture.run_for(MILLISECOND).await;
        assert_eq!(
            vec![spot_bbo(), spot_trade(), spot_trade()],
            topics_of(&produced)
        );
        let bbo = expect_bbo(&produced[0]);
        assert_eq!(5, bbo.sequence);
        assert_eq!(fixed("2343.54"), bbo.bid_price);
        assert_eq!(fixed("96.2171"), bbo.ask_size);
        assert_eq!(
            NonZeroU64::new(1_792_881_786_559_123_000),
            bbo.exchange_time_nanoseconds
        );
        assert_eq!(
            NOW_NANOSECONDS,
            bbo.latency_metric.kernel_receive_time_nanoseconds
        );
        for (market_data, sequence) in produced[1..].iter().zip([1, 2]) {
            let trade = expect_trade(market_data);
            assert_eq!(sequence, trade.sequence);
            assert_eq!(Side::Sell, trade.taker_side);
            assert_eq!(fixed("80586.3"), trade.price);
            assert_eq!(fixed("0.0015"), trade.size);
            assert_eq!(
                NonZeroU64::new(1_792_881_786_559_123_000),
                trade.exchange_time_nanoseconds
            );
            assert_eq!(
                NOW_NANOSECONDS,
                trade.latency_metric.kernel_receive_time_nanoseconds
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn spot_trades_and_aggregate_trades_share_one_sbe_stream() {
        let mut fixture = BinanceFixture::new(false);
        fixture.subscribe(&[spot_trade()]).await;
        let mut connection = fixture.expect_spot();
        expect_request(&mut connection, SUBSCRIBE, &["btcusdt@trade"]);
        fixture.subscribe(&[spot_aggregate_trade()]).await;
        connection.expect_nothing_received();

        let transaction_time_microseconds = 1_792_881_786_559_123;
        connection.send(Message::binary(encode_trades(
            "BTCUSDT",
            transaction_time_microseconds,
            &[sbe_fill(1, 100, 1, true), sbe_fill(2, 99, 3, true)],
        )));
        let produced = fixture.run_for(MILLISECOND).await;
        assert_eq!(
            vec![spot_trade(), spot_trade(), spot_aggregate_trade()],
            topics_of(&produced)
        );
        let fills: Vec<(u64, FixedDecimal, FixedDecimal)> = produced[..2]
            .iter()
            .map(expect_trade)
            .map(|trade| (trade.sequence, trade.price, trade.size))
            .collect();
        assert_eq!(
            vec![(1, fixed("100"), fixed("1")), (2, fixed("99"), fixed("3")),],
            fills
        );
        let aggregate = expect_aggregate_trade(&produced[2]);
        assert_eq!(spot_aggregate_trade().instrument, aggregate.instrument);
        assert_eq!(fixed("99.25"), aggregate.price);
        assert_eq!(fixed("4"), aggregate.size);
        assert_eq!(Side::Sell, aggregate.taker_side);
        assert_eq!(2, aggregate.sequence);
        assert_eq!(
            NonZeroU64::new(1_792_881_786_559_123_000),
            aggregate.exchange_time_nanoseconds
        );
        assert_eq!(
            NOW_NANOSECONDS,
            aggregate.latency_metric.kernel_receive_time_nanoseconds
        );

        fixture.unsubscribe(&[spot_trade()]).await;
        connection.expect_nothing_received();
        connection.send(Message::binary(encode_trades(
            "BTCUSDT",
            transaction_time_microseconds,
            &[sbe_fill(3, 100, 1, false)],
        )));
        let produced = fixture.run_for(MILLISECOND).await;
        assert_eq!(vec![spot_aggregate_trade()], topics_of(&produced));
        assert_eq!(Side::Buy, expect_aggregate_trade(&produced[0]).taker_side);

        fixture.unsubscribe(&[spot_aggregate_trade()]).await;
        assert_eq!(normal_close(), connection.expect_received());
    }

    #[tokio::test(start_paused = true)]
    async fn a_frame_that_is_not_one_taker_order_yields_no_aggregate() {
        let mut fixture = BinanceFixture::new(false);
        fixture.subscribe(&[spot_aggregate_trade()]).await;
        let connection = fixture.expect_spot();
        connection.send(Message::binary(encode_trades(
            "BTCUSDT",
            1,
            &[sbe_fill(1, 100, 1, true), sbe_fill(2, 101, 1, false)],
        )));
        connection.send(Message::binary(encode_trades(
            "BTCUSDT",
            1,
            &[sbe_fill(3, 100, 1, true), sbe_fill(-1, 100, 1, true)],
        )));
        connection.send(Message::binary(encode_trades(
            "BTCUSDT",
            1,
            &[sbe_fill(4, 100, 0, true)],
        )));
        connection.send(Message::binary(encode_trades("BTCUSDT", 1, &[])));
        assert!(fixture.run_for(MILLISECOND).await.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn perpetual_aggregate_trades_come_from_the_market_endpoint() {
        let mut fixture = BinanceFixture::new(true);
        fixture
            .subscribe(&[perpetual_trade(), perpetual_aggregate_trade()])
            .await;
        let mut futures = fixture.expect_futures();
        expect_request(&mut futures, SUBSCRIBE, &["btcusdt@trade"]);
        let mut market = fixture.expect_futures_market();
        expect_request(&mut market, SUBSCRIBE, &["btcusdt@aggTrade"]);
        fixture.expect_no_new_connection();
        fixture.expect_phanes_asked_for(&[]);

        market.send(Message::text(
            json!({"stream": "btcusdt@aggTrade", "data": {"e": "aggTrade", "E": 1_794_415_042_275_u64,
                "a": 3_516_577_516_u64, "s": "BTCUSDT", "p": "74306.60", "q": "0.033", "nq": "0.033",
                "f": 8_256_744_487_u64, "l": 8_256_744_489_u64, "T": 1_794_415_042_160_u64, "m": false,
                "st": 1}})
            .to_string(),
        ));
        let produced = fixture.run_for(MILLISECOND).await;
        assert_eq!(vec![perpetual_aggregate_trade()], topics_of(&produced));
        let aggregate = expect_aggregate_trade(&produced[0]);
        assert_eq!(fixed("74306.60"), aggregate.price);
        assert_eq!(fixed("0.033"), aggregate.size);
        assert_eq!(Side::Buy, aggregate.taker_side);
        assert_eq!(8_256_744_489, aggregate.sequence);
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_batch_forgets_a_topic_added_to_a_shared_stream() {
        let mut fixture = BinanceFixture::new(false);
        fixture.subscribe(&[spot_trade()]).await;
        let mut connection = fixture.expect_spot();
        expect_request(&mut connection, SUBSCRIBE, &["btcusdt@trade"]);
        fixture
            .venue(BinanceEndpoint::FuturesPublic)
            .respond_with(refuse_requests());

        fixture
            .connector
            .subscribe(&HashSet::from([spot_aggregate_trade(), perpetual_trade()]))
            .await
            .expect_err("a rejected request is expected to fail the batch");
        connection.expect_nothing_received();
        connection.send(Message::binary(encode_trades(
            "BTCUSDT",
            1,
            &[sbe_fill(1, 100, 1, true)],
        )));
        let produced = fixture.run_for(MILLISECOND).await;
        assert_eq!(vec![spot_trade()], topics_of(&produced));
    }

    #[tokio::test(start_paused = true)]
    async fn events_arriving_before_the_answer_are_kept() {
        let mut fixture = BinanceFixture::new(false);
        fixture.subscribe(&[perpetual_bbo()]).await;
        let futures = fixture.expect_futures();
        futures.send(book_ticker("btcusdt@bookTicker", 1));
        fixture.subscribe(&[ether_perpetual_bbo()]).await;

        let produced = fixture.run_for(MILLISECOND).await;
        assert_eq!(vec![perpetual_bbo()], topics_of(&produced));
    }

    #[tokio::test(start_paused = true)]
    async fn a_preferred_endpoint_still_serves_the_other_endpoint() {
        let mut fixture = BinanceFixture::new(false);
        fixture.subscribe(&[spot_bbo(), perpetual_bbo()]).await;
        let mut spot = fixture.expect_spot();
        let mut futures = fixture.expect_futures();
        expect_request(&mut spot, SUBSCRIBE, &["btcusdt@bestBidAsk"]);
        expect_request(&mut futures, SUBSCRIBE, &["btcusdt@bookTicker"]);
        spot.send(Message::binary(encode_best_bid_ask(
            "BTCUSDT",
            1_792_881_786_559_123,
            5,
        )));
        futures.send(book_ticker("btcusdt@bookTicker", 7));

        let produced_topics = topics_of(&fixture.run_for(MILLISECOND).await);

        assert_eq!(2, produced_topics.len());
        assert!(produced_topics.contains(&spot_bbo()));
        assert!(produced_topics.contains(&perpetual_bbo()));
    }

    #[tokio::test(start_paused = true)]
    async fn venue_ping_is_answered() {
        let mut fixture = BinanceFixture::new(false);
        fixture.subscribe(&[perpetual_bbo()]).await;
        let mut connection = fixture.expect_futures();
        expect_request(&mut connection, SUBSCRIBE, &["btcusdt@bookTicker"]);
        connection.send(Message::Ping(Bytes::from_static(b"venue")));

        assert!(fixture.run_for(MILLISECOND).await.is_empty());
        assert_eq!(
            Message::Pong(Bytes::from_static(b"venue")),
            connection.expect_received()
        );
        fixture.expect_connected_endpoints(&[BinanceEndpoint::FuturesPublic]);
    }

    #[tokio::test(start_paused = true)]
    async fn lost_connection_is_restored_with_every_stream() {
        let mut fixture = BinanceFixture::new(false);
        fixture
            .subscribe(&[perpetual_bbo(), ether_perpetual_bbo(), spot_bbo()])
            .await;
        let mut spot = fixture.expect_spot();
        expect_request(&mut spot, SUBSCRIBE, &["btcusdt@bestBidAsk"]);
        let futures = fixture.expect_futures();
        futures.break_read();

        assert!(fixture.run_for(MILLISECOND).await.is_empty());
        let mut restored = fixture.expect_futures();
        expect_request(
            &mut restored,
            SUBSCRIBE,
            &["btcusdt@bookTicker", "ethusdt@bookTicker"],
        );
        spot.expect_nothing_received();
        restored.send(book_ticker("btcusdt@bookTicker", 2));
        let produced = fixture.run_for(MILLISECOND).await;
        assert_eq!(vec![perpetual_bbo()], topics_of(&produced));
        fixture.expect_phanes_asked_for(&[sbe_gnosis_id(false)]);
    }

    #[tokio::test(start_paused = true)]
    async fn restore_backs_off_and_alerts_after_repeated_failures() {
        let mut fixture = BinanceFixture::new(false);
        fixture.subscribe(&[perpetual_bbo()]).await;
        let futures = fixture.expect_futures();
        fixture
            .venue(BinanceEndpoint::FuturesPublic)
            .refuse_connections();
        futures.break_read();

        let mut until_alert = Duration::ZERO;
        for failures in 1..FAILURES_BEFORE_ALERT {
            until_alert += retry_delay(failures);
        }
        fixture.run_for(until_alert - MILLISECOND).await;
        assert!(fixture.alert.alerts().is_empty());
        fixture.run_for(2 * MILLISECOND).await;
        let alerts = fixture.alert.alerts();
        assert_eq!(1, alerts.len());
        assert!(alerts[0].contains("FuturesPublic"), "{alerts:?}");
        assert!(alerts[0].contains("refused"), "{alerts:?}");

        fixture
            .venue(BinanceEndpoint::FuturesPublic)
            .accept_connections();
        fixture
            .run_for(retry_delay(FAILURES_BEFORE_ALERT) + MILLISECOND)
            .await;
        let mut restored = fixture.expect_futures();
        expect_request(&mut restored, SUBSCRIBE, &["btcusdt@bookTicker"]);
        assert!(
            fixture
                .connector
                .endpoint_state(BinanceEndpoint::FuturesPublic)
                .restore_plan
                .is_none()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn silent_connection_is_pinged_then_restored() {
        let mut fixture = BinanceFixture::new(false);
        let heartbeat = HEARTBEAT;
        fixture.subscribe(&[spot_bbo()]).await;
        let mut connection = fixture.expect_spot();
        expect_request(&mut connection, SUBSCRIBE, &["btcusdt@bestBidAsk"]);

        fixture
            .run_for(heartbeat.ping_after_idle - MILLISECOND)
            .await;
        connection.expect_nothing_received();
        fixture.run_for(2 * MILLISECOND).await;
        assert_eq!(Message::Ping(Bytes::new()), connection.expect_received());

        let until_dead = heartbeat.dead_after_silence - heartbeat.ping_after_idle;
        fixture.run_for(until_dead).await;
        assert_eq!(Message::Ping(Bytes::new()), connection.expect_received());
        let mut restored = fixture.expect_spot();
        expect_request(&mut restored, SUBSCRIBE, &["btcusdt@bestBidAsk"]);
        fixture.expect_connected_endpoints(&[BinanceEndpoint::SpotSbe]);
    }

    #[tokio::test(start_paused = true)]
    async fn venue_close_is_echoed_and_the_connection_restored() {
        let mut fixture = BinanceFixture::new(false);
        fixture.subscribe(&[spot_bbo(), perpetual_bbo()]).await;
        let mut spot = fixture.expect_spot();
        expect_request(&mut spot, SUBSCRIBE, &["btcusdt@bestBidAsk"]);
        let mut futures = fixture.expect_futures();
        expect_request(&mut futures, SUBSCRIBE, &["btcusdt@bookTicker"]);
        let frame_option = Some(CloseFrame {
            code: CloseCode::Away,
            reason: Utf8Bytes::from_static("server shutdown"),
        });
        futures.send(Message::Close(frame_option.clone()));

        fixture.run_for(MILLISECOND).await;
        assert_eq!(Message::Close(frame_option), futures.expect_received());
        spot.expect_nothing_received();
        fixture.expect_futures();
        fixture.expect_connected_endpoints(&[
            BinanceEndpoint::SpotSbe,
            BinanceEndpoint::FuturesPublic,
        ]);
    }

    #[tokio::test(start_paused = true)]
    async fn server_shutdown_forces_reconnect() {
        let mut fixture = BinanceFixture::new(false);
        fixture.subscribe(&[perpetual_bbo()]).await;
        let futures = fixture.expect_futures();
        futures.send(Message::text(r#"{"e":"serverShutdown"}"#));

        fixture.run_for(MILLISECOND).await;
        let mut restored = fixture.expect_futures();
        expect_request(&mut restored, SUBSCRIBE, &["btcusdt@bookTicker"]);
    }

    #[tokio::test(start_paused = true)]
    async fn disconnect_closes_every_connection_for_good() {
        let mut fixture = BinanceFixture::new(false);
        fixture
            .subscribe(&[spot_bbo(), spot_trade(), perpetual_bbo()])
            .await;
        let mut connections = vec![fixture.expect_spot(), fixture.expect_futures()];
        fixture.expect_no_new_connection();

        fixture.connector.disconnect().await;
        fixture.expect_connected_endpoints(&[]);
        for connection in &mut connections {
            connection.expect_received();
            assert_eq!(normal_close(), connection.expect_received());
        }
        assert!(fixture.run_for(Duration::from_secs(60)).await.is_empty());
        fixture.expect_no_new_connection();
    }

    #[test]
    fn stream_descriptions_tell_spot_and_perpetual_apart() {
        let topics = HashSet::from([spot_bbo(), spot_trade(), perpetual_bbo()]);
        assert_eq!(
            "SpotSbe [btcusdt@bestBidAsk, btcusdt@trade], FuturesPublic [btcusdt@bookTicker]",
            describe_streams(&group_streams_by_endpoint(&topics))
        );
    }

    /// Reaches the real venue, so run it by hand: `cargo test live_futures_endpoints -- --ignored`.
    /// Spot needs an SBE key from Phanes, which the long-running local setup covers instead.
    #[tokio::test]
    #[ignore = "connects to Binance"]
    async fn live_futures_endpoints_deliver_bbo_trades_and_depth() {
        for demo in [false, true] {
            let context = test_connector_context();
            let mut connector = BinanceConnector::new(
                demo,
                |_| TungsteniteClient::with_background_runtime(Handle::current()),
                context.gnosis_client,
                context.notifier,
                RealClock,
                HttpDepthSnapshots::new(demo, context.rest_client),
                Handle::current(),
            );
            let topics = HashSet::from([
                perpetual_bbo(),
                perpetual_trade(),
                perpetual_aggregate_trade(),
                perpetual_order_book(),
            ]);
            connector
                .subscribe(&topics)
                .await
                .expect("Binance is expected to accept the subscriptions");
            let mut received = HashSet::new();
            let mut order_book_option = None;
            timeout(Duration::from_secs(60), async {
                while received.len() < topics.len() {
                    let market_data = connector.next_event().await;
                    received.insert(market_data.topic());
                    if let MarketData::OrderBook(order_book) = market_data {
                        order_book_option = Some(order_book);
                    }
                }
            })
            .await
            .expect("every topic is expected to deliver within a minute");
            let order_book = order_book_option.expect("a depth topic is expected to deliver");
            assert_eq!(10, order_book.bids().len());
            assert_eq!(10, order_book.asks().len());
            assert!(
                order_book
                    .bids()
                    .windows(2)
                    .all(|levels| levels[0].price > levels[1].price)
            );
            assert!(
                order_book
                    .asks()
                    .windows(2)
                    .all(|levels| levels[0].price < levels[1].price)
            );
            assert!(
                order_book
                    .bids()
                    .iter()
                    .chain(order_book.asks())
                    .all(|level| level.size > FixedDecimal::ZERO)
            );
            assert!(order_book.sequence > 0);
            assert!(order_book.exchange_time_nanoseconds.is_some());
            connector.disconnect().await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_reconnecting_endpoint_does_not_block_live_endpoints() {
        let mut fixture = BinanceFixture::new(false);
        let spot_kline = topic(Currency::Btc, UnderlyingType::Spot, MarketDataType::Kline);
        fixture.subscribe(&[spot_kline, perpetual_bbo()]).await;
        let spot_json = fixture.expect_connection(BinanceEndpoint::SpotJson, None);
        let futures = fixture.expect_futures();

        // Break SpotJson and make its reconnect hang/refuse while FuturesPublic sends a live BBO.
        fixture
            .venue(BinanceEndpoint::SpotJson)
            .refuse_connections();
        spot_json.break_read();
        futures.send(book_ticker("btcusdt@bookTicker", 42));

        let produced = fixture.run_for(MILLISECOND).await;
        assert_eq!(vec![perpetual_bbo()], topics_of(&produced));
        assert_eq!(42, expect_bbo(&produced[0]).sequence);
    }

    #[tokio::test(start_paused = true)]
    async fn bounded_preferred_streak_prevents_starving_other_endpoints() {
        let mut fixture = BinanceFixture::new(false);
        fixture.subscribe(&[spot_bbo(), perpetual_bbo()]).await;
        let spot = fixture.expect_spot();
        let futures = fixture.expect_futures();

        // Flood FuturesPublic with more than MAX_PREFERRED_STREAK frames alongside one SpotSbe frame.
        let flood_count = (MAX_PREFERRED_STREAK + 4) as u64;
        for sequence in 1..=flood_count {
            futures.send(book_ticker("btcusdt@bookTicker", sequence));
        }
        spot.send(Message::binary(encode_best_bid_ask(
            "BTCUSDT",
            1_792_881_786_559_123,
            999,
        )));

        let mut saw_spot_index = None;
        for step in 0..=flood_count {
            let event = fixture.connector.next_event().await;
            if event.topic() == spot_bbo() {
                saw_spot_index = Some(step as usize);
                break;
            }
        }
        let saw_spot_index =
            saw_spot_index.expect("SpotSbe must not be starved by a futures flood");
        let max_wait = MAX_PREFERRED_STREAK + 1;
        assert!(
            saw_spot_index <= max_wait,
            "SpotSbe waited {saw_spot_index} frames (limit {max_wait})"
        );
    }
}
