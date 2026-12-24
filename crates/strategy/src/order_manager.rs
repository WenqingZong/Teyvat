//! The strategy's order manager: receives explicit place/cancel commands, owns the order entry
//! connections and sends requests directly from the strategy main thread.

use std::collections::{HashMap, HashSet};
use std::time::Instant;

use rust_decimal::Decimal;
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tracing::{info, warn};

use crate::order::{
    ClientOrderId, DesiredState, ExchangeReport, Order, OrderId, OrderStatus, OrderType,
    PreCheckCancelRejectionReason, PreCheckPlaceRejectionReason, PreCheckRejection, RequestId,
};
use crate::order_entry::{
    OrderEntryBackgroundHandle, OrderEntryConnectRequest, OrderEntryConnection, OrderEntryKey,
    OrderEntrySession,
};
use crate::order_request::{InflightRequestManager, RequestKind};
use layline::time::get_current_timestamp_nanoseconds;
use layline::types::{Instrument, InstrumentRule, InstrumentRules};

/// One normalized order fact from an exchange.
#[derive(Debug)]
pub struct OrderUpdate {
    pub instrument: Instrument,
    pub client_order_id: ClientOrderId,
    pub order_id_option: Option<OrderId>,
    pub report: ExchangeReport,
}

/// A strategy command that could not enter the transport.
#[derive(Debug, thiserror::Error)]
pub enum OrderCommandError {
    #[error("no order entry connection is ready for {instrument}")]
    NoOrderEntryConnection { instrument: Instrument },
    #[error("order {client_order_id} is not known")]
    OrderNotFound { client_order_id: ClientOrderId },
    #[error("no instrument rule is available for {instrument}")]
    MissingInstrumentRule { instrument: Instrument },
    #[error("amend is not implemented yet")]
    AmendNotImplemented,
    #[error("order pre-check rejected: {0:?}")]
    PreCheckRejection(PreCheckRejection),
}

struct OrderEntryState {
    generation: u64,
    connection: Option<Box<dyn OrderEntryConnection>>,
}

/// Owns one strategy's orders and order entry connections.
pub struct OrderManager {
    orders: HashMap<ClientOrderId, Order>,
    inflight_requests: InflightRequestManager,
    instrument_rules: InstrumentRules,
    order_entries: HashMap<OrderEntryKey, OrderEntryState>,
    background: OrderEntryBackgroundHandle,
    order_entry_session_receiver: UnboundedReceiver<OrderEntrySession>,
}

impl Default for OrderManager {
    fn default() -> Self {
        let (request_sender, _request_receiver) = unbounded_channel::<OrderEntryConnectRequest>();
        let (_session_sender, order_entry_session_receiver) =
            unbounded_channel::<OrderEntrySession>();
        Self {
            orders: HashMap::new(),
            inflight_requests: InflightRequestManager::default(),
            instrument_rules: InstrumentRules::new(),
            order_entries: HashMap::new(),
            background: OrderEntryBackgroundHandle::new(request_sender),
            order_entry_session_receiver,
        }
    }
}

impl OrderManager {
    pub(crate) fn new(
        background: OrderEntryBackgroundHandle,
        order_entry_session_receiver: UnboundedReceiver<OrderEntrySession>,
        instrument_rules: InstrumentRules,
        order_entry_keys: &HashSet<OrderEntryKey>,
    ) -> Self {
        let mut order_entries = HashMap::new();
        for key in order_entry_keys {
            order_entries.insert(
                *key,
                OrderEntryState {
                    generation: 0,
                    connection: None,
                },
            );
            background.connect(*key, 0);
        }
        Self {
            orders: HashMap::new(),
            inflight_requests: InflightRequestManager::default(),
            instrument_rules,
            order_entries,
            background,
            order_entry_session_receiver,
        }
    }

    pub(crate) fn update_instrument_rules(&mut self, instrument_rules: InstrumentRules) {
        self.instrument_rules = instrument_rules;
    }

    pub fn instrument_rule(&self, instrument: Instrument) -> Option<&InstrumentRule> {
        self.instrument_rules.get(&instrument)
    }

    /// All orders this strategy still considers in flight. The caller gets a read-only view.
    pub fn in_flight_orders(&self) -> &HashMap<ClientOrderId, Order> {
        &self.orders
    }

    /// Sends a new order. The caller supplies the client order id, which is the strategy's
    /// nanosecond timestamp. Success means the request was handed to the transport, not that the
    /// exchange accepted it.
    pub fn place(&mut self, order: Order) -> Result<(), OrderCommandError> {
        let request_id = next_request_id();
        let client_order_id = order.client_order_id.clone();
        self.inflight_requests
            .start(request_id, client_order_id.clone(), RequestKind::Place);

        if let Some(reason) = validate_new_order(&order) {
            self.inflight_requests.abort(request_id);
            return Err(order_command_error_pre_check_place(request_id, reason));
        }
        if self.orders.contains_key(&order.client_order_id) {
            self.inflight_requests.abort(request_id);
            return Err(order_command_error_pre_check_place(
                request_id,
                PreCheckPlaceRejectionReason::DuplicateClientOrderId,
            ));
        }
        let key = OrderEntryKey::of(order.instrument);
        let Some(entry) = self.order_entries.get(&key) else {
            self.inflight_requests.abort(request_id);
            return Err(OrderCommandError::NoOrderEntryConnection {
                instrument: order.instrument,
            });
        };
        if entry.connection.is_none() {
            self.inflight_requests.abort(request_id);
            return Err(OrderCommandError::NoOrderEntryConnection {
                instrument: order.instrument,
            });
        }
        let Some(rule) = self.instrument_rules.get(&order.instrument).cloned() else {
            self.inflight_requests.abort(request_id);
            return Err(OrderCommandError::MissingInstrumentRule {
                instrument: order.instrument,
            });
        };

        let mut order = order;
        order.waiting_place = Some(request_id);
        let send_result = {
            let entry = self
                .order_entries
                .get_mut(&key)
                .expect("the order entry was checked above");
            let connection = entry
                .connection
                .as_mut()
                .expect("the order entry connection was checked above");
            connection.send_place(&order, &rule.exchange_symbol, request_id)
        };
        self.orders.insert(client_order_id.clone(), order);
        if let Err(error) = send_result {
            warn!("sending order {client_order_id} failed: {error:#}");
            self.disconnect(key);
        } else {
            self.inflight_requests.mark_sent(request_id);
        }
        info!("accepted place for order {client_order_id}");
        Ok(())
    }

    /// Sends a cancel for a known order. The order remains in the in-flight table until an exchange
    /// result finishes it.
    // AI TODO: 这里应该是用我们已经定义好的ClientOrderId alias type, 而不是&str
    pub fn cancel(&mut self, client_order_id: &ClientOrderId) -> Result<(), OrderCommandError> {
        let Some((instrument, waiting_cancel)) = self
            .orders
            .get(client_order_id)
            .map(|order| (order.instrument, order.waiting_cancel.is_some()))
        else {
            return Err(OrderCommandError::OrderNotFound {
                client_order_id: client_order_id.to_owned(),
            });
        };
        let request_id = next_request_id();
        self.inflight_requests
            .start(request_id, client_order_id.to_owned(), RequestKind::Cancel);
        if waiting_cancel {
            self.inflight_requests.abort(request_id);
            return Err(OrderCommandError::PreCheckRejection(
                PreCheckRejection::CancelRejected {
                    request_id,
                    reason: PreCheckCancelRejectionReason::CancelAlreadyInFlight,
                },
            ));
        }
        let key = OrderEntryKey::of(instrument);
        let Some(entry) = self.order_entries.get(&key) else {
            self.inflight_requests.abort(request_id);
            return Err(OrderCommandError::NoOrderEntryConnection { instrument });
        };
        if entry.connection.is_none() {
            self.inflight_requests.abort(request_id);
            return Err(OrderCommandError::NoOrderEntryConnection { instrument });
        }
        let Some(rule) = self.instrument_rules.get(&instrument).cloned() else {
            self.inflight_requests.abort(request_id);
            return Err(OrderCommandError::MissingInstrumentRule { instrument });
        };

        self.orders
            .get_mut(client_order_id)
            .expect("the order was checked above")
            .cancel(request_id);
        let send_result = {
            let entry = self
                .order_entries
                .get_mut(&key)
                .expect("the order entry was checked above");
            let connection = entry
                .connection
                .as_mut()
                .expect("the order entry connection was checked above");
            connection.send_cancel(client_order_id, &rule.exchange_symbol, request_id)
        };
        if let Err(error) = send_result {
            warn!("sending cancel for order {client_order_id} failed: {error:#}");
            self.disconnect(key);
        } else {
            self.inflight_requests.mark_sent(request_id);
        }
        info!("accepted cancel for order {client_order_id}");
        Ok(())
    }

    /// Amend is part of the strategy-facing interface but the exchange requests are not wired yet.
    pub fn amend(
        &mut self,
        _client_order_id: &str,
        _price: Decimal,
        _size: Decimal,
    ) -> Result<(), OrderCommandError> {
        Err(OrderCommandError::AmendNotImplemented)
    }

    /// Installs connections completed by the background service and drops stale generations.
    pub(crate) fn poll_background(&mut self) {
        while let Ok(session) = self.order_entry_session_receiver.try_recv() {
            let OrderEntrySession {
                key,
                generation,
                connection,
            } = session;
            let Some(entry) = self.order_entries.get_mut(&key) else {
                let exchange = key.exchange;
                let underlying_type = key.underlying_type;
                panic!(
                    "received an order entry session for an unknown key: {exchange:?} {underlying_type:?}"
                );
            };
            if entry.generation != generation || entry.connection.is_some() {
                let exchange = key.exchange;
                let underlying_type = key.underlying_type;
                let current_generation = entry.generation;
                warn!(
                    "dropping stale order entry session for {exchange:?} {underlying_type:?}: generation={generation}, current={current_generation}"
                );
                continue;
            }
            entry.connection = Some(connection);
            let exchange = key.exchange;
            let underlying_type = key.underlying_type;
            info!(
                "installed order entry connection for {exchange:?} {underlying_type:?}, generation {generation}"
            );
        }
    }

    /// Polls each installed connection when it next needs reading, writing or heartbeat work.
    pub(crate) fn poll_connections(&mut self, now: Instant) {
        let mut disconnected = Vec::new();
        for (key, entry) in &mut self.order_entries {
            // A missing connection is normal while the background service establishes or
            // replaces it.
            let Some(connection) = entry.connection.as_mut() else {
                continue;
            };
            if now < connection.next_poll_time() {
                continue;
            }
            if let Err(error) = connection.poll(now) {
                let exchange = key.exchange;
                let underlying_type = key.underlying_type;
                warn!(
                    "order entry connection for {exchange:?} {underlying_type:?} disconnected: {error:#}"
                );
                entry.connection = None;
                entry.generation = entry.generation.saturating_add(1);
                disconnected.push((*key, entry.generation));
            }
        }
        for (key, generation) in disconnected {
            self.background.connect(key, generation);
        }
    }

    fn disconnect(&mut self, key: OrderEntryKey) {
        let generation = {
            let Some(entry) = self.order_entries.get_mut(&key) else {
                let exchange = key.exchange;
                let underlying_type = key.underlying_type;
                panic!(
                    "cannot disconnect an unknown order entry key: {exchange:?} {underlying_type:?}"
                );
            };
            if entry.connection.take().is_none() {
                let exchange = key.exchange;
                let underlying_type = key.underlying_type;
                panic!(
                    "order entry connection for {exchange:?} {underlying_type:?} was already disconnected"
                );
            }
            entry.generation = entry.generation.saturating_add(1);
            entry.generation
        };
        self.background.connect(key, generation);
    }

    pub fn on_order_update(&mut self, update: OrderUpdate) {
        info!("OrderManager received order update: {update:?}");
    }
}

fn next_request_id() -> RequestId {
    get_current_timestamp_nanoseconds()
}

fn order_command_error_pre_check_place(
    request_id: RequestId,
    reason: PreCheckPlaceRejectionReason,
) -> OrderCommandError {
    OrderCommandError::PreCheckRejection(PreCheckRejection::PlaceRejected { request_id, reason })
}

fn validate_new_order(order: &Order) -> Option<PreCheckPlaceRejectionReason> {
    if order.status != OrderStatus::New {
        return Some(PreCheckPlaceRejectionReason::StatusNotNew);
    }
    if order.desired_state != DesiredState::Live {
        return Some(PreCheckPlaceRejectionReason::DesiredStateNotLive);
    }
    if order.order_id.is_some() {
        return Some(PreCheckPlaceRejectionReason::OrderIdAlreadyPresent);
    }
    if !order.filled_size.is_zero() {
        return Some(PreCheckPlaceRejectionReason::FilledSizeNotZero);
    }
    if order.waiting_place.is_some()
        || order.waiting_cancel.is_some()
        || order.waiting_amend.is_some()
    {
        return Some(PreCheckPlaceRejectionReason::WaitingRequestPresent);
    }
    if order.size <= Decimal::ZERO {
        return Some(PreCheckPlaceRejectionReason::NonPositiveSize);
    }
    if order.order_type == OrderType::Limit && order.price <= Decimal::ZERO {
        return Some(PreCheckPlaceRejectionReason::NonPositiveLimitPrice);
    }
    None
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};
    use std::time::Instant;

    use rust_decimal::dec;
    use tokio::sync::mpsc::unbounded_channel;

    use super::*;
    use crate::order_entry::{OrderEntryConnectRequest, OrderEntrySession};
    use crate::order_request::RequestStatus;
    use layline::testing::test_instrument;
    use layline::types::{Currency, Exchange, InstrumentRule, Side, UnderlyingType};

    #[derive(Default)]
    struct MockConnection {
        sent: Arc<Mutex<Vec<String>>>,
    }

    impl OrderEntryConnection for MockConnection {
        fn send_place(
            &mut self,
            order: &Order,
            _exchange_symbol: &str,
            request_id: RequestId,
        ) -> anyhow::Result<()> {
            self.sent
                .lock()
                .expect("the mock lock is not poisoned")
                .push(format!("place {} {}", order.client_order_id, request_id));
            Ok(())
        }

        fn send_cancel(
            &mut self,
            client_order_id: &ClientOrderId,
            _exchange_symbol: &str,
            request_id: RequestId,
        ) -> anyhow::Result<()> {
            self.sent
                .lock()
                .expect("the mock lock is not poisoned")
                .push(format!("cancel {client_order_id} {request_id}"));
            Ok(())
        }

        fn poll(&mut self, _now: Instant) -> anyhow::Result<()> {
            Ok(())
        }

        fn next_poll_time(&self) -> Instant {
            Instant::now()
        }
    }

    fn instrument() -> Instrument {
        test_instrument(
            Exchange::Binance,
            Currency::Btc,
            Currency::Usdt,
            UnderlyingType::Spot,
        )
    }

    fn rule() -> InstrumentRule {
        InstrumentRule {
            exchange_symbol: "BTCUSDT".to_owned(),
            price_step: dec!(0.01),
            quantity_step: dec!(0.001),
            minimum_quantity: dec!(0.001),
            minimum_notional_size: dec!(5),
        }
    }

    fn order(instrument: Instrument, client_order_id: &str) -> Order {
        Order {
            client_order_id: client_order_id.to_owned(),
            desired_state: DesiredState::Live,
            filled_size: dec!(0),
            instrument,
            order_id: None,
            order_type: OrderType::Limit,
            post_only: false,
            price: dec!(100),
            reduce_only: false,
            side: Side::Buy,
            size: dec!(0.1),
            status: OrderStatus::New,
            waiting_amend: None,
            waiting_cancel: None,
            waiting_place: None,
        }
    }

    fn manager(
        instrument: Instrument,
    ) -> (
        OrderManager,
        tokio::sync::mpsc::UnboundedReceiver<OrderEntryConnectRequest>,
        tokio::sync::mpsc::UnboundedSender<OrderEntrySession>,
    ) {
        let (request_sender, request_receiver) = unbounded_channel();
        let (session_sender, session_receiver) = unbounded_channel();
        let background = OrderEntryBackgroundHandle::new(request_sender);
        let rules = InstrumentRules::from([(instrument, rule())]);
        let keys = HashSet::from([OrderEntryKey::of(instrument)]);
        let manager = OrderManager::new(background, session_receiver, rules, &keys);
        (manager, request_receiver, session_sender)
    }

    #[test]
    fn place_without_a_session_is_rejected_and_leaves_no_order() {
        let instrument = instrument();
        let (mut manager, _requests, _events) = manager(instrument);
        let result = manager.place(order(instrument, "1"));
        assert!(matches!(
            result,
            Err(OrderCommandError::NoOrderEntryConnection { .. })
        ));
        assert!(manager.in_flight_orders().is_empty());
        let missing_client_order_id = "missing".to_owned();
        assert!(matches!(
            manager.cancel(&missing_client_order_id),
            Err(OrderCommandError::OrderNotFound { .. })
        ));
        assert!(matches!(
            manager.amend("missing", dec!(100), dec!(1)),
            Err(OrderCommandError::AmendNotImplemented)
        ));
    }

    #[test]
    fn place_and_cancel_are_handed_to_the_installed_session() {
        let instrument = instrument();
        let (mut manager, _requests, sessions) = manager(instrument);
        let sent = Arc::new(Mutex::new(Vec::new()));
        sessions
            .send(OrderEntrySession {
                key: OrderEntryKey::of(instrument),
                generation: 0,
                connection: Box::new(MockConnection {
                    sent: Arc::clone(&sent),
                }),
            })
            .expect("the session receiver is alive");
        manager.poll_background();
        manager
            .place(order(instrument, "1"))
            .expect("the place is accepted");
        let placed_order = manager
            .in_flight_orders()
            .get("1")
            .expect("the placed order is in flight");
        let place_request_id = placed_order
            .waiting_place
            .expect("the place request is recorded");
        assert_eq!(
            Some(RequestStatus::PendingAck),
            manager.inflight_requests.status(place_request_id)
        );
        manager
            .cancel(&"1".to_owned())
            .expect("the cancel is accepted");
        let canceled_order = manager
            .in_flight_orders()
            .get("1")
            .expect("the order stays in flight until the exchange answers");
        let cancel_request_id = canceled_order
            .waiting_cancel
            .expect("the cancel request is recorded");
        assert_eq!(DesiredState::Canceled, canceled_order.desired_state);
        assert_eq!(
            Some(RequestStatus::PendingAck),
            manager.inflight_requests.status(cancel_request_id)
        );
        let sent_entries = sent.lock().expect("the mock lock is not poisoned");
        assert_eq!(2, sent_entries.len());
        assert!(sent_entries[0].starts_with("place 1 "));
        assert!(sent_entries[1].starts_with("cancel 1 "));
    }

    #[test]
    fn duplicate_place_is_a_place_precheck_rejection() {
        let instrument = instrument();
        let (mut manager, _requests, sessions) = manager(instrument);
        sessions
            .send(OrderEntrySession {
                key: OrderEntryKey::of(instrument),
                generation: 0,
                connection: Box::new(MockConnection::default()),
            })
            .expect("the session receiver is alive");
        manager.poll_background();
        manager
            .place(order(instrument, "1"))
            .expect("the first place is accepted");
        let duplicate_result = manager.place(order(instrument, "1"));
        assert!(matches!(
            duplicate_result,
            Err(OrderCommandError::PreCheckRejection(
                PreCheckRejection::PlaceRejected {
                    reason: PreCheckPlaceRejectionReason::DuplicateClientOrderId,
                    ..
                }
            ))
        ));
        assert_eq!(1, manager.in_flight_orders().len());
    }
}
