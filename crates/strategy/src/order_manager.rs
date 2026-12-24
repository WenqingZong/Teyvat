//! The strategy's order manager: receives explicit place/cancel commands, owns the order entry
//! sessions and sends requests directly from the strategy main thread.

use std::collections::HashMap;
use std::time::Instant;

use rust_decimal::Decimal;
use tokio::sync::mpsc::UnboundedReceiver;
use tracing::{info, warn};

use crate::order::{
    ClientOrderId, DesiredState, ExchangeReport, Order, OrderId, OrderStatus, OrderType,
};
use crate::order_entry::{
    OrderEntryBackgroundHandle, OrderEntryEvent, OrderEntryKey, OrderEntrySession,
};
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
    #[error("order {client_order_id} is already in flight")]
    DuplicateClientOrderId { client_order_id: ClientOrderId },
    #[error("no instrument rule is available for {instrument}")]
    MissingInstrumentRule { instrument: Instrument },
    #[error("amend is not implemented yet")]
    AmendNotImplemented,
    #[error("invalid new order: {reason}")]
    InvalidOrder { reason: &'static str },
}

struct OrderEntryState {
    generation: u64,
    session: Option<Box<dyn OrderEntrySession>>,
}

/// Owns one strategy's orders and order entry connections.
pub struct OrderManager {
    orders: HashMap<ClientOrderId, Order>,
    instrument_rules: InstrumentRules,
    order_entries: HashMap<OrderEntryKey, OrderEntryState>,
    background: OrderEntryBackgroundHandle,
    // AI TODO: 这里应该改成order entry event receiver, 一切为了让读者在阅读代码时, 就能直接猜到这个字段是干嘛的, 降低理解成本
    order_entry_events: UnboundedReceiver<OrderEntryEvent>,
}

impl OrderManager {
    pub(crate) fn new(
        background: OrderEntryBackgroundHandle,
        order_entry_events: UnboundedReceiver<OrderEntryEvent>,
        instrument_rules: InstrumentRules,
        // AI TODO: 这里, 我没有看到任何必须依赖order entry key顺序的地方, 所以使用Vec不是一个好选择, &HashSet就可以了, 这样还多了一层去重保证.
        order_entry_keys: Vec<OrderEntryKey>,
    ) -> Self {
        let mut order_entries = HashMap::new();
        for key in order_entry_keys {
            order_entries.insert(
                key,
                OrderEntryState {
                    generation: 0,
                    session: None,
                },
            );
        }
        for key in order_entries.keys() {
            background.connect(*key, 0);
        }
        Self {
            orders: HashMap::new(),
            instrument_rules,
            order_entries,
            background,
            order_entry_events,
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
        // AI TODO: validate, 和下面Duplicated client order id都可以归类于PreCheckPlaceRejectionReason, 可以直接添加到那个enum里. 甚至整个PreCheckRejection都可以作为一个变体加入OrderCommandError, 这样OrderCommandError里就可以同时表现工程上的错误(比如交易所未连接)和订单建模里的数学error了 (比如duplicated client order id等)
        self.validate_new_order(&order)?;
        // AI TODO: DuplicatedClientOrderId, 这也是个PreCheckRejectionReason, 可以直接添加到PreCheckRejectionReason的enum里.
        if self.orders.contains_key(&order.client_order_id) {
            return Err(OrderCommandError::DuplicateClientOrderId {
                client_order_id: order.client_order_id,
            });
        }
        let key = OrderEntryKey::of(order.instrument);
        let Some(entry) = self.order_entries.get(&key) else {
            return Err(OrderCommandError::NoOrderEntryConnection {
                instrument: order.instrument,
            });
        };
        if entry.session.is_none() {
            return Err(OrderCommandError::NoOrderEntryConnection {
                instrument: order.instrument,
            });
        }
        let Some(rule) = self.instrument_rules.get(&order.instrument).cloned() else {
            return Err(OrderCommandError::MissingInstrumentRule {
                instrument: order.instrument,
            });
        };
        let client_order_id = order.client_order_id.clone();
        let order_for_send = order.clone();
        self.orders.insert(client_order_id.clone(), order);
        let send_result = {
            let entry = self
                .order_entries
                .get_mut(&key)
                .expect("the order entry was checked above");
            let session = entry
                .session
                .as_mut()
                .expect("the order entry session was checked above");
            session.send_place(&order_for_send, &rule.exchange_symbol)
        };
        if let Err(error) = send_result {
            warn!("sending order {client_order_id} failed: {error:#}");
            self.disconnect(key);
        }
        info!("accepted place for order {client_order_id}");
        // AI TODO: 这里, 应该把inflight request的状态修改为pending Ack吧? 还是你已经做了相关的操作但是我没注意到?
        Ok(())
    }

    /// Sends a cancel for a known order. The order leaves the in-flight table once the request has
    /// been handed to the transport; this round has no response parsing to confirm the cancel.
    pub fn cancel(&mut self, client_order_id: &str) -> Result<(), OrderCommandError> {
        let Some(order_for_send) = self.orders.get(client_order_id).cloned() else {
            return Err(OrderCommandError::OrderNotFound {
                client_order_id: client_order_id.to_owned(),
            });
        };
        let key = OrderEntryKey::of(order_for_send.instrument);
        let Some(entry) = self.order_entries.get(&key) else {
            return Err(OrderCommandError::NoOrderEntryConnection {
                instrument: order_for_send.instrument,
            });
        };
        if entry.session.is_none() {
            return Err(OrderCommandError::NoOrderEntryConnection {
                instrument: order_for_send.instrument,
            });
        }
        let Some(rule) = self
            .instrument_rules
            .get(&order_for_send.instrument)
            .cloned()
        else {
            return Err(OrderCommandError::MissingInstrumentRule {
                instrument: order_for_send.instrument,
            });
        };
        let send_result = {
            let entry = self
                .order_entries
                .get_mut(&key)
                .expect("the order entry was checked above");
            let session = entry
                .session
                .as_mut()
                .expect("the order entry session was checked above");
            session.send_cancel(client_order_id, &rule.exchange_symbol)
        };
        // AI TODO: 这里错的离谱了, 你只是把cancel请求发送出去了, 还没收到交易所的确认取消回复呢, 所以, 你应该只把对应order的waiting_cancel请求对应的状态, 从pending sent修改为pending ack, 这才是符合我们对于order状态机定义的.
        self.orders.remove(client_order_id);
        if let Err(error) = send_result {
            warn!("sending cancel for order {client_order_id} failed: {error:#}");
            self.disconnect(key);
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
        while let Ok(event) = self.order_entry_events.try_recv() {
            let OrderEntryEvent {
                key,
                generation,
                session,
            } = event;
            let Some(entry) = self.order_entries.get_mut(&key) else {
                // AI TODO: 这里要说明收到的key具体是什么, 否则事后核查日志debug时很苦恼, 并且立刻panic, 不要带着问题运行.
                warn!("received an order entry connection for an unknown key");
                continue;
            };
            if entry.generation != generation || entry.session.is_some() {
                let exchange = key.exchange;
                let underlying_type = key.underlying_type;
                let current_generation = entry.generation;
                warn!(
                    "dropping stale order entry connection for {exchange:?} {underlying_type:?}: generation={generation}, current={current_generation}"
                );
                continue;
            }
            entry.session = Some(session);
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
            let Some(session) = entry.session.as_mut() else {
                // AI TODO: 这里, 也应该立刻panic, 然后让我们开始核查. 不要带着问题继续运行.
                // 如果这行代码被执行了, 说明我们的实现, 在其他地方有大问题, 需要debug修改的.
                continue;
            };
            if now < session.next_poll_time() {
                continue;
            }
            if let Err(error) = session.poll(now) {
                let exchange = key.exchange;
                let underlying_type = key.underlying_type;
                warn!(
                    "order entry connection for {exchange:?} {underlying_type:?} disconnected: {error:#}"
                );
                entry.session = None;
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
                // AI TODO: 同理, 这里也得是panic
                return;
            };
            if entry.session.take().is_none() {
                // AI TODO: 同理, 这里也得是panic
                return;
            }
            entry.generation = entry.generation.saturating_add(1);
            entry.generation
        };
        self.background.connect(key, generation);
    }

    fn validate_new_order(&self, order: &Order) -> Result<(), OrderCommandError> {
        if order.status != OrderStatus::New {
            return Err(OrderCommandError::InvalidOrder {
                reason: "a new order must have status New",
            });
        }
        if order.desired_state != DesiredState::Live {
            return Err(OrderCommandError::InvalidOrder {
                reason: "a new order must desire Live",
            });
        }
        if order.order_id.is_some() {
            return Err(OrderCommandError::InvalidOrder {
                reason: "a new order must not have an exchange order id",
            });
        }
        if !order.filled_size.is_zero() {
            return Err(OrderCommandError::InvalidOrder {
                reason: "a new order must have no filled size",
            });
        }
        if order.waiting_place.is_some()
            || order.waiting_cancel.is_some()
            || order.waiting_amend.is_some()
        {
            return Err(OrderCommandError::InvalidOrder {
                reason: "a new order must have no waiting request",
            });
        }
        if order.size <= Decimal::ZERO {
            return Err(OrderCommandError::InvalidOrder {
                reason: "order size must be positive",
            });
        }
        if order.order_type == OrderType::Limit && order.price <= Decimal::ZERO {
            return Err(OrderCommandError::InvalidOrder {
                reason: "a limit order must have a positive price",
            });
        }
        Ok(())
    }

    pub fn on_order_update(&mut self, update: OrderUpdate) {
        info!("OrderManager received order update: {update:?}");
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};
    use std::time::Instant;

    use rust_decimal::dec;
    use tokio::sync::mpsc::unbounded_channel;

    use super::*;
    use crate::order_entry::{OrderEntryConnectRequest, OrderEntryEvent};
    use layline::testing::test_instrument;
    use layline::types::{Currency, Exchange, InstrumentRule, Side, UnderlyingType};

    #[derive(Default)]
    struct MockSession {
        sent: Arc<Mutex<Vec<String>>>,
    }

    impl OrderEntrySession for MockSession {
        fn send_place(&mut self, order: &Order, _exchange_symbol: &str) -> anyhow::Result<()> {
            self.sent
                .lock()
                .expect("the mock lock is not poisoned")
                .push(format!("place {}", order.client_order_id));
            Ok(())
        }

        fn send_cancel(
            &mut self,
            client_order_id: &str,
            _exchange_symbol: &str,
        ) -> anyhow::Result<()> {
            self.sent
                .lock()
                .expect("the mock lock is not poisoned")
                .push(format!("cancel {client_order_id}"));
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
        tokio::sync::mpsc::UnboundedSender<OrderEntryEvent>,
    ) {
        let (request_sender, request_receiver) = unbounded_channel();
        let (event_sender, event_receiver) = unbounded_channel();
        let background = OrderEntryBackgroundHandle::new(request_sender);
        let rules = InstrumentRules::from([(instrument, rule())]);
        let manager = OrderManager::new(
            background,
            event_receiver,
            rules,
            vec![OrderEntryKey::of(instrument)],
        );
        (manager, request_receiver, event_sender)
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
        assert!(matches!(
            manager.cancel("missing"),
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
        let (mut manager, _requests, events) = manager(instrument);
        let sent = Arc::new(Mutex::new(Vec::new()));
        events
            .send(OrderEntryEvent {
                key: OrderEntryKey::of(instrument),
                generation: 0,
                session: Box::new(MockSession {
                    sent: Arc::clone(&sent),
                }),
            })
            .expect("the event receiver is alive");
        manager.poll_background();
        manager
            .place(order(instrument, "1"))
            .expect("the place is accepted");
        assert_eq!(1, manager.in_flight_orders().len());
        manager.cancel("1").expect("the cancel is accepted");
        assert!(manager.in_flight_orders().is_empty());
        assert_eq!(
            vec!["place 1".to_owned(), "cancel 1".to_owned()],
            *sent.lock().expect("the mock lock is not poisoned")
        );
    }
}
