//! Venue-neutral state for a connector's WebSocket connection per endpoint: the topics it feeds,
//! its restore schedule, and its outbound request pacing timestamp.

use std::array::from_fn;
use std::collections::HashMap;
use std::fmt::Display;
use std::marker::PhantomData;
use std::time::Duration;

use tokio::time::Instant;

use layline::backoff::exponential_backoff;
use layline::types::Topic;
use layline::websocket::{Heartbeat, WebSocketClient, WebSocketConnection};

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
    /// True while an async TCP/TLS/WS reconnect is running for this endpoint.
    pub(crate) restoring: bool,
    /// In-flight non-blocking `SUBSCRIBE` sent after a reconnect: `(request_id, deadline)`.
    pub(crate) pending_restore_request: Option<(u64, Instant)>,
    /// When the last outbound control frame was sent on this connection, for pacing.
    pub(crate) last_request_sent_at: Option<Instant>,
}

#[derive(Clone, Copy)]
pub(crate) struct RestorePlan {
    pub(crate) scheduled_at: Instant,
    pub(crate) consecutive_failures: u32,
}

/// One websocket connection per endpoint, with its topics, restore schedule, and outbound request
/// pacing timestamp.
pub(crate) struct EndpointSet<const COUNT: usize, Endpoint: EndpointId, Client> {
    endpoints: [EndpointState<Client>; COUNT],
    create_websocket: Box<dyn FnMut(Endpoint) -> Client>,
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
            Self::new_state(create_websocket(endpoint), heartbeat)
        });
        Self {
            endpoints,
            create_websocket: Box::new(create_websocket),
            _endpoint: PhantomData,
        }
    }

    fn new_state(client: Client, heartbeat: Heartbeat) -> EndpointState<Client> {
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
    pub(crate) fn is_connected(&self, endpoint: Endpoint) -> bool {
        self.state(endpoint).connection.is_connected()
    }

    pub(crate) fn state(&self, endpoint: Endpoint) -> &EndpointState<Client> {
        &self.endpoints[endpoint.index()]
    }

    pub(crate) fn state_mut(&mut self, endpoint: Endpoint) -> &mut EndpointState<Client> {
        &mut self.endpoints[endpoint.index()]
    }

    pub(crate) fn states_mut(&mut self) -> &mut [EndpointState<Client>; COUNT] {
        &mut self.endpoints
    }

    #[inline]
    pub(crate) fn topics_for_key(&self, endpoint: Endpoint, key: &str) -> Option<&[Topic]> {
        self.endpoints[endpoint.index()]
            .topics_by_key
            .get(key)
            .map(Vec::as_slice)
    }

    pub(crate) fn next_restore_at(&self) -> Option<Instant> {
        self.endpoints
            .iter()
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
            .filter_map(|state| state.pending_restore_request.map(|(_, deadline)| deadline))
            .min()
    }

    pub(crate) fn expired_restore_requests(&self, now: Instant) -> Vec<Endpoint> {
        let mut endpoints = Vec::new();
        for (endpoint_index, state) in self.endpoints.iter().enumerate() {
            if state
                .pending_restore_request
                .is_some_and(|(_, deadline)| deadline <= now)
            {
                endpoints.push(Endpoint::from_index(endpoint_index));
            }
        }
        endpoints
    }

    pub(crate) fn due_endpoints(&self, now: Instant) -> Vec<Endpoint> {
        let mut endpoints = Vec::new();
        for (endpoint_index, state) in self.endpoints.iter().enumerate() {
            if !state.restoring
                && state.pending_restore_request.is_none()
                && state
                    .restore_plan
                    .is_some_and(|restore_plan| restore_plan.scheduled_at <= now)
            {
                endpoints.push(Endpoint::from_index(endpoint_index));
            }
        }
        endpoints
    }

    /// Records topics by venue key and returns the sorted keys this connection had not seen yet.
    pub(crate) fn record_topics(
        &mut self,
        endpoint: Endpoint,
        topics_by_key: &TopicsByKey,
    ) -> Vec<String> {
        let state = self.state_mut(endpoint);
        let mut added_keys = Vec::new();
        let mut ordered_keys: Vec<&String> = topics_by_key.keys().collect();
        ordered_keys.sort();

        for key in ordered_keys {
            let topics = &topics_by_key[key];
            if let Some(recorded) = state.topics_by_key.get_mut(key) {
                for topic in topics {
                    if !recorded.contains(topic) {
                        recorded.push(*topic);
                    }
                }
                continue;
            }
            state.topics_by_key.insert(key.clone(), topics.clone());
            added_keys.push(key.clone());
        }
        added_keys
    }

    /// Forgets topics by venue key; returns the sorted keys that no longer feed any topic.
    pub(crate) fn forget_topics(
        &mut self,
        endpoint: Endpoint,
        topics_by_key: &TopicsByKey,
    ) -> Vec<String> {
        let state = self.state_mut(endpoint);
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
        emptied_keys.sort();
        emptied_keys
    }

    pub(crate) fn clear_restore(&mut self, endpoint: Endpoint) {
        let state = self.state_mut(endpoint);
        state.restore_plan = None;
        state.restoring = false;
        state.pending_restore_request = None;
    }

    pub(crate) fn restore_failures(&self, endpoint: Endpoint) -> u32 {
        self.state(endpoint)
            .restore_plan
            .map_or(0, |restore_plan| restore_plan.consecutive_failures)
    }

    /// Schedules a restore with backoff; returns the consecutive failure count.
    pub(crate) fn schedule_restore(
        &mut self,
        endpoint: Endpoint,
        initial: Duration,
        maximum: Duration,
    ) -> u32 {
        let state = self.state_mut(endpoint);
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
    pub(crate) fn schedule_immediate_restore(&mut self, endpoint: Endpoint) {
        let state = self.state_mut(endpoint);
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
        for state in &mut self.endpoints {
            state.topics_by_key.clear();
            state.restore_plan = None;
            state.restoring = false;
            state.pending_restore_request = None;
            if state.connection.is_connected() {
                state.connection.close().await;
            }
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
    async fn records_topics_by_key_and_forgets_emptied_keys() {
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
        let topics_by_key: TopicsByKey = ["zeta", "alpha"]
            .into_iter()
            .map(|key| (key.to_owned(), vec![dummy_topic]))
            .collect();

        let added = set.record_topics(DummyEndpoint::Main, &topics_by_key);
        assert_eq!(vec!["alpha".to_owned(), "zeta".to_owned()], added);
        assert!(
            set.record_topics(DummyEndpoint::Main, &topics_by_key)
                .is_empty()
        );
        assert_eq!(
            Some([dummy_topic].as_slice()),
            set.topics_for_key(DummyEndpoint::Main, "alpha")
        );

        let removed = set.forget_topics(DummyEndpoint::Main, &topics_by_key);
        assert_eq!(vec!["alpha".to_owned(), "zeta".to_owned()], removed);
        assert!(set.state(DummyEndpoint::Main).topics_by_key.is_empty());
    }
}
