//! Venue-neutral state for a connector that owns one or more sharded WebSocket connections per
//! endpoint.
//!
//! Each endpoint starts with a single shard (zero-overhead common path) and automatically opens
//! additional shards when a connection reaches the venue's per-connection stream limit.

use std::array::from_fn;
use std::collections::HashMap;
use std::fmt::Display;
use std::marker::PhantomData;
use std::time::Duration;

use tokio::time::Instant;

use layline::backoff::exponential_backoff;
use layline::types::Topic;
use layline::websocket::{Heartbeat, WebSocketClient, WebSocketConnection};

/// Maximum WebSocket connection shards per endpoint (`2 * 1024 = 2048` streams per endpoint),
/// keeping hot-path polling 100% stack-allocated without `Box::pin` or `select_all`.
pub(crate) const MAX_SHARDS_PER_ENDPOINT: usize = 2;

/// A venue's websocket endpoint enum.
pub(crate) trait EndpointId: Copy + Eq + Ord + Display {
    fn index(self) -> usize;
    fn from_index(index: usize) -> Self;
}

/// The venue's subscription key (Binance stream name, OKX channel) mapped to the topics it feeds:
/// usually one, but one venue stream may feed several, as Binance spot `@trade` feeds both trades and
/// aggregate trades.
pub(crate) type TopicsByKey = HashMap<String, Vec<Topic>>;

pub(crate) struct EndpointState<Client> {
    pub(crate) connection: WebSocketConnection<Client>,
    pub(crate) topics_by_key: TopicsByKey,
    /// Set while the venue may lack some of `topics_by_key`: after a lost connection or failed request.
    pub(crate) restore_plan: Option<RestorePlan>,
    /// True while a background task is performing TCP/TLS/WS reconnect for this shard.
    pub(crate) restoring: bool,
    /// In-flight non-blocking `SUBSCRIBE` sent after a background reconnect: `(request_id, deadline)`.
    pub(crate) pending_restore_request: Option<(u64, Instant)>,
    /// When the last outbound control frame was sent on this shard, for per-connection pacing.
    pub(crate) last_request_sent_at: Option<Instant>,
}

#[derive(Clone, Copy)]
pub(crate) struct RestorePlan {
    pub(crate) scheduled_at: Instant,
    pub(crate) consecutive_failures: u32,
}

/// One or more sharded websocket connections per endpoint, with each shard's topics, restore
/// schedule, and outbound request pacing timestamp.
pub(crate) struct EndpointSet<const COUNT: usize, Endpoint: EndpointId, Client> {
    endpoints: [Vec<EndpointState<Client>>; COUNT],
    create_websocket: Box<dyn FnMut(Endpoint) -> Client>,
    heartbeat: Heartbeat,
    _endpoint: PhantomData<Endpoint>,
}

impl<const COUNT: usize, Endpoint: EndpointId, Client: WebSocketClient>
    EndpointSet<COUNT, Endpoint, Client>
{
    pub(crate) fn new(
        mut create_websocket: impl FnMut(Endpoint) -> Client + 'static,
        heartbeat: Heartbeat,
    ) -> Self {
        let endpoints = from_fn(|index| {
            let endpoint = Endpoint::from_index(index);
            vec![Self::new_shard(create_websocket(endpoint), heartbeat)]
        });
        Self {
            endpoints,
            create_websocket: Box::new(create_websocket),
            heartbeat,
            _endpoint: PhantomData,
        }
    }

    fn new_shard(client: Client, heartbeat: Heartbeat) -> EndpointState<Client> {
        EndpointState {
            connection: WebSocketConnection::new(client, heartbeat),
            topics_by_key: HashMap::new(),
            restore_plan: None,
            restoring: false,
            pending_restore_request: None,
            last_request_sent_at: None,
        }
    }

    pub(crate) fn new_client(&mut self, endpoint: Endpoint) -> Client {
        (self.create_websocket)(endpoint)
    }

    #[cfg(test)]
    pub(crate) fn any_sharded(&self) -> bool {
        self.endpoints.iter().any(|shards| shards.len() > 1)
    }

    /// Disjoint mutable borrows of up to two shards per endpoint for zero-allocation stack `select!`.
    pub(crate) fn shards_pair_mut(
        &mut self,
    ) -> [(
        &mut EndpointState<Client>,
        Option<&mut EndpointState<Client>>,
    ); COUNT] {
        self.endpoints.each_mut().map(|shards| {
            let (first, rest) = shards.split_first_mut().expect("shard 0 always exists");
            (first, rest.first_mut())
        })
    }

    pub(crate) fn shards(&self, endpoint: Endpoint) -> &[EndpointState<Client>] {
        &self.endpoints[endpoint.index()]
    }

    pub(crate) fn shard(&self, endpoint: Endpoint, shard_index: usize) -> &EndpointState<Client> {
        &self.endpoints[endpoint.index()][shard_index]
    }

    pub(crate) fn shard_mut(
        &mut self,
        endpoint: Endpoint,
        shard_index: usize,
    ) -> &mut EndpointState<Client> {
        &mut self.endpoints[endpoint.index()][shard_index]
    }

    #[inline]
    pub(crate) fn topics_for_shard_key(
        &self,
        endpoint: Endpoint,
        shard_index: usize,
        key: &str,
    ) -> Option<&[Topic]> {
        self.endpoints[endpoint.index()][shard_index]
            .topics_by_key
            .get(key)
            .map(Vec::as_slice)
    }

    #[cfg(test)]
    pub(crate) fn is_connected(&self, endpoint: Endpoint) -> bool {
        self.endpoints[endpoint.index()]
            .iter()
            .any(|shard| shard.connection.is_connected())
    }

    pub(crate) fn next_restore_at(&self) -> Option<Instant> {
        self.endpoints
            .iter()
            .flat_map(|shards| shards.iter())
            .filter(|state| !state.restoring && state.pending_restore_request.is_none())
            .filter_map(|state| {
                state
                    .restore_plan
                    .map(|restore_plan| restore_plan.scheduled_at)
            })
            .min()
    }

    pub(crate) fn next_restore_timeout(&self) -> Option<Instant> {
        self.endpoints
            .iter()
            .flat_map(|shards| shards.iter())
            .filter_map(|state| state.pending_restore_request.map(|(_, deadline)| deadline))
            .min()
    }

    pub(crate) fn expired_restore_requests(&self, now: Instant) -> Vec<(Endpoint, usize)> {
        self.endpoints
            .iter()
            .enumerate()
            .flat_map(|(endpoint_index, shards)| {
                let endpoint = Endpoint::from_index(endpoint_index);
                shards
                    .iter()
                    .enumerate()
                    .filter(move |(_, state)| {
                        state
                            .pending_restore_request
                            .is_some_and(|(_, deadline)| deadline <= now)
                    })
                    .map(move |(shard_index, _)| (endpoint, shard_index))
            })
            .collect()
    }

    pub(crate) fn due_shards(&self, now: Instant) -> Vec<(Endpoint, usize)> {
        self.endpoints
            .iter()
            .enumerate()
            .flat_map(|(endpoint_index, shards)| {
                let endpoint = Endpoint::from_index(endpoint_index);
                shards
                    .iter()
                    .enumerate()
                    .filter(move |(_, state)| {
                        !state.restoring
                            && state.pending_restore_request.is_none()
                            && state
                                .restore_plan
                                .is_some_and(|restore_plan| restore_plan.scheduled_at <= now)
                    })
                    .map(move |(shard_index, _)| (endpoint, shard_index))
            })
            .collect()
    }

    /// Records topics by venue key across shards, opening new shards whenever existing ones reach
    /// `max_streams_per_connection`. Returns `(shard_index, added_keys)` for each shard that
    /// received new keys.
    pub(crate) fn record_topics(
        &mut self,
        endpoint: Endpoint,
        topics_by_key: &TopicsByKey,
        max_streams_per_connection: usize,
    ) -> Vec<(usize, Vec<String>)> {
        assert!(
            max_streams_per_connection > 0,
            "max_streams_per_connection must be positive"
        );
        let shards = &mut self.endpoints[endpoint.index()];
        let mut added_by_shard: HashMap<usize, Vec<String>> = HashMap::new();
        let mut ordered_keys: Vec<&String> = topics_by_key.keys().collect();
        ordered_keys.sort();

        for key in ordered_keys {
            let topics = &topics_by_key[key];
            if let Some(existing_shard) = shards
                .iter_mut()
                .find(|shard| shard.topics_by_key.contains_key(key))
            {
                let recorded = existing_shard
                    .topics_by_key
                    .get_mut(key)
                    .expect("key exists");
                for topic in topics {
                    if !recorded.contains(topic) {
                        recorded.push(*topic);
                    }
                }
                continue;
            }
            let shard_index = match shards
                .iter()
                .position(|shard| shard.topics_by_key.len() < max_streams_per_connection)
            {
                Some(index) => index,
                None => {
                    assert!(
                        shards.len() < MAX_SHARDS_PER_ENDPOINT,
                        "endpoint {endpoint} exceeded {MAX_SHARDS_PER_ENDPOINT} connection shards"
                    );
                    let client = (self.create_websocket)(endpoint);
                    shards.push(Self::new_shard(client, self.heartbeat));
                    shards.len() - 1
                }
            };
            shards[shard_index]
                .topics_by_key
                .insert(key.clone(), topics.clone());
            added_by_shard
                .entry(shard_index)
                .or_default()
                .push(key.clone());
        }

        let mut changes: Vec<(usize, Vec<String>)> = added_by_shard.into_iter().collect();
        changes.sort_by_key(|(shard_index, _)| *shard_index);
        changes
    }

    /// Forgets topics from whichever shard owns each key; returns `(shard_index, emptied_keys)`.
    pub(crate) fn forget_topics(
        &mut self,
        endpoint: Endpoint,
        topics_by_key: &TopicsByKey,
    ) -> Vec<(usize, Vec<String>)> {
        let shards = &mut self.endpoints[endpoint.index()];
        let mut removed_by_shard = Vec::new();
        for (shard_index, state) in shards.iter_mut().enumerate() {
            let mut emptied_keys = Vec::new();
            for (key, topics) in topics_by_key {
                let Some(recorded) = state.topics_by_key.get_mut(key) else {
                    continue;
                };
                recorded.retain(|topic| !topics.contains(topic));
                if recorded.is_empty() {
                    state.topics_by_key.remove(key);
                    emptied_keys.push(key.clone());
                }
            }
            if !emptied_keys.is_empty() {
                emptied_keys.sort();
                removed_by_shard.push((shard_index, emptied_keys));
            }
        }
        removed_by_shard
    }

    /// Drops empty disconnected trailing shards beyond shard 0 so sharded endpoints return to the
    /// single-shard fast path after unsubscribing.
    pub(crate) fn prune_empty_shards(&mut self, endpoint: Endpoint) {
        let shards = &mut self.endpoints[endpoint.index()];
        while shards.len() > 1
            && shards.last().is_some_and(|shard| {
                shard.topics_by_key.is_empty() && !shard.connection.is_connected()
            })
        {
            shards.pop();
        }
    }

    pub(crate) fn clear_restore(&mut self, endpoint: Endpoint, shard_index: usize) {
        let state = self.shard_mut(endpoint, shard_index);
        state.restore_plan = None;
        state.restoring = false;
        state.pending_restore_request = None;
    }

    pub(crate) fn restore_failures(&self, endpoint: Endpoint, shard_index: usize) -> u32 {
        self.shard(endpoint, shard_index)
            .restore_plan
            .map_or(0, |restore_plan| restore_plan.consecutive_failures)
    }

    /// Schedules a restore with backoff; returns the consecutive failure count.
    pub(crate) fn schedule_restore(
        &mut self,
        endpoint: Endpoint,
        shard_index: usize,
        initial: Duration,
        maximum: Duration,
    ) -> u32 {
        let state = self.shard_mut(endpoint, shard_index);
        let consecutive_failures = state
            .restore_plan
            .map_or(0, |restore_plan| restore_plan.consecutive_failures)
            + 1;
        state.restore_plan = if state.topics_by_key.is_empty() {
            None
        } else {
            Some(RestorePlan {
                scheduled_at: Instant::now()
                    + exponential_backoff(consecutive_failures, initial, maximum),
                consecutive_failures,
            })
        };
        consecutive_failures
    }

    /// Schedules an immediate restore without counting a failure.
    pub(crate) fn schedule_immediate_restore(&mut self, endpoint: Endpoint, shard_index: usize) {
        let state = self.shard_mut(endpoint, shard_index);
        state.restore_plan = if state.topics_by_key.is_empty() {
            None
        } else {
            Some(RestorePlan {
                scheduled_at: Instant::now(),
                consecutive_failures: 0,
            })
        };
    }

    pub(crate) async fn disconnect_all(&mut self) {
        for shards in &mut self.endpoints {
            for state in shards.iter_mut() {
                state.topics_by_key.clear();
                state.restore_plan = None;
                state.restoring = false;
                state.pending_restore_request = None;
                if state.connection.is_connected() {
                    state.connection.close().await;
                }
            }
            shards.truncate(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fmt::{Formatter, Result as FormatResult};
    use std::num::NonZeroU64;

    use super::*;
    use layline::testing::{MockClock, test_instrument, test_topic};
    use layline::types::{Currency, Exchange, MarketDataType, UnderlyingType};
    use layline::websocket::Keepalive;
    use layline::websocket::testing::MockVenue;

    #[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
    enum DummyEndpoint {
        Main,
    }

    impl Display for DummyEndpoint {
        fn fmt(&self, formatter: &mut Formatter<'_>) -> FormatResult {
            formatter.write_str("Main")
        }
    }

    impl EndpointId for DummyEndpoint {
        fn index(self) -> usize {
            0
        }

        fn from_index(index: usize) -> Self {
            assert_eq!(0, index);
            Self::Main
        }
    }

    const HEARTBEAT: Heartbeat = Heartbeat {
        ping_after_idle: Duration::from_secs(10),
        dead_after_silence: Duration::from_secs(30),
        close_timeout: Duration::from_secs(2),
        connect_timeout: Duration::from_secs(2),
        keepalive: Keepalive::PingFrame,
    };

    #[tokio::test]
    async fn exceeds_per_connection_limit_opens_additional_shards() {
        let venue = MockVenue::new();
        let clock = MockClock::new(NonZeroU64::new(1).expect("not zero"));
        let mut set = EndpointSet::<1, DummyEndpoint, _>::new(
            move |_| venue.client(clock.clone()),
            HEARTBEAT,
        );
        let dummy_topic = test_topic(
            test_instrument(
                Exchange::Binance,
                Currency::Btc,
                Currency::Usdt,
                UnderlyingType::Perpetual,
            ),
            MarketDataType::Bbo,
        );
        let topics_by_key: TopicsByKey = (0..205)
            .map(|index| (format!("sym{index}@bookTicker"), vec![dummy_topic]))
            .collect();

        let changes = set.record_topics(DummyEndpoint::Main, &topics_by_key, 200);
        assert!(set.any_sharded());
        assert_eq!(2, set.shards(DummyEndpoint::Main).len());
        assert_eq!(2, changes.len());
        assert_eq!(200, changes[0].1.len());
        assert_eq!(5, changes[1].1.len());

        let removed = set.forget_topics(DummyEndpoint::Main, &topics_by_key);
        assert_eq!(2, removed.len());
        set.prune_empty_shards(DummyEndpoint::Main);
        assert!(!set.any_sharded());
        assert_eq!(1, set.shards(DummyEndpoint::Main).len());
    }
}
