//! Hot Core 1's venue-agnostic order manager.
//!
//! Performs synchronous pre-trade checks (including `InstrumentRule` tick, lot and notional bounds),
//! tracks in-flight orders and requests in memory, enqueues `Copy` `OrderCommand`s into the SPSC
//! ring toward Hot Core 2, and advances state on normalized events returning from Hot Core 2.

use std::collections::{HashMap, HashSet};

use rust_decimal::Decimal;
use tracing::{info, warn};

use crate::order::{
    ClientOrderId, DesiredState, ExchangeReport, Order, OrderStatus, OrderType,
    PreCheckCancelRejectionReason, PreCheckPlaceRejectionReason, PreCheckRejection, RequestId,
};
use crate::order_rate_limit::OrderRateLimiters;
use crate::order_request::{InflightRequestManager, RequestKind, RequestStatus};
use crate::protocol::{
    CancelOrderCommand, ExchangeSymbol, OrderCommand, OrderUpdate, PlaceOrderCommand,
    VenueMarketKey,
};
use crate::spsc::SpscSender;
use leyline::time::get_current_timestamp_nanoseconds;
use leyline::types::{Instrument, InstrumentRule, InstrumentRules};

const DEFAULT_COMMAND_QUEUE_CAPACITY: usize = 64;

/// A strategy command rejected synchronously on Hot Core 1 before entering the SPSC command queue.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum OrderCommandError {
    #[error("no order entry connection is ready for {instrument}")]
    NoOrderEntryConnection { instrument: Instrument },
    #[error("no instrument rule is available for {instrument}")]
    MissingInstrumentRule { instrument: Instrument },
    #[error("exchange symbol {symbol:?} for {instrument} exceeds fixed buffer bounds")]
    InvalidExchangeSymbol {
        instrument: Instrument,
        symbol: String,
    },
    #[error("the execution command queue to Hot Core 2 is full")]
    CommandQueueFull,
    #[error("amend is not implemented yet")]
    AmendNotImplemented,
    #[error("order pre-check rejected: {0:?}")]
    PreCheckRejection(PreCheckRejection),
}

/// Reason an `OrderEvent` was emitted to the strategy after `OrderManager` updated its local state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderEventKind {
    /// An exchange report advanced (or acknowledged) the order.
    Exchange(ExchangeReport),
    /// Hot Core 2 popped the command after its socket had already closed; zero bytes were sent, so
    /// the command was cleanly rolled back locally.
    CommandNotSent {
        request_id: RequestId,
        kind: RequestKind,
    },
}

/// Post-transition notification delivered to `Strategy::on_order_event`.
///
/// Terminal orders (`Filled`, `Canceled`, `Rejected`) have already been removed from
/// [`OrderManager::in_flight_orders`] when this event fires; `order` carries their final snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderEvent {
    pub order: Order,
    pub kind: OrderEventKind,
}

/// Owns one strategy's in-flight orders, in-flight requests, order rate limiters and outbound
/// command ring on Core 1.
pub struct OrderManager {
    orders: HashMap<ClientOrderId, Order>,
    inflight_requests: InflightRequestManager,
    instrument_rules: InstrumentRules,
    ready_markets: HashSet<VenueMarketKey>,
    rate_limiters: OrderRateLimiters,
    command_sender: SpscSender<OrderCommand>,
}

impl Default for OrderManager {
    fn default() -> Self {
        let (command_sender, _command_receiver) =
            crate::spsc::spsc_channel(DEFAULT_COMMAND_QUEUE_CAPACITY);
        Self::new(
            command_sender,
            InstrumentRules::new(),
            OrderRateLimiters::default(),
        )
    }
}

impl OrderManager {
    pub fn new(
        command_sender: SpscSender<OrderCommand>,
        instrument_rules: InstrumentRules,
        rate_limiters: OrderRateLimiters,
    ) -> Self {
        Self {
            orders: HashMap::new(),
            inflight_requests: InflightRequestManager::default(),
            instrument_rules,
            ready_markets: HashSet::new(),
            rate_limiters,
            command_sender,
        }
    }

    pub fn update_instrument_rules(&mut self, instrument_rules: InstrumentRules) {
        self.instrument_rules = instrument_rules;
    }

    pub fn instrument_rule(&self, instrument: Instrument) -> Option<&InstrumentRule> {
        self.instrument_rules.get(&instrument)
    }

    pub fn is_market_ready(&self, venue_market_key: VenueMarketKey) -> bool {
        self.ready_markets.contains(&venue_market_key)
    }

    /// All orders this strategy still considers in flight. Terminal orders are removed at once.
    pub fn in_flight_orders(&self) -> &HashMap<ClientOrderId, Order> {
        &self.orders
    }

    /// Validates `order` synchronously on Core 1 and enqueues a `Place` command for Core 2.
    pub fn place(&mut self, order: Order) -> Result<RequestId, OrderCommandError> {
        let request_id = get_current_timestamp_nanoseconds();
        if self.orders.contains_key(&order.client_order_id) {
            return Err(order_command_error_pre_check_place(
                request_id,
                PreCheckPlaceRejectionReason::DuplicateClientOrderId,
            ));
        }
        let Some(rule) = self.instrument_rules.get(&order.instrument) else {
            return Err(OrderCommandError::MissingInstrumentRule {
                instrument: order.instrument,
            });
        };
        if let Some(reason) = new_order_pre_check(&order, rule) {
            return Err(order_command_error_pre_check_place(request_id, reason));
        }
        let (venue_market_key, exchange_symbol) =
            self.resolve_ready_market(order.instrument, rule)?;
        if self.command_sender.is_full() {
            return Err(OrderCommandError::CommandQueueFull);
        }
        if let Err(retry_after) = self
            .rate_limiters
            .try_acquire(venue_market_key, RequestKind::Place)
        {
            return Err(order_command_error_pre_check_place(
                request_id,
                PreCheckPlaceRejectionReason::RateLimitExceeds { retry_after },
            ));
        }

        let client_order_id = order.client_order_id;
        let command = OrderCommand::Place(PlaceOrderCommand {
            request_id,
            client_order_id,
            venue_market_key,
            exchange_symbol,
            side: order.side,
            order_type: order.order_type,
            price: order.price,
            size: order.size,
            post_only: order.post_only,
            reduce_only: order.reduce_only,
        });
        self.command_sender
            .try_send(command)
            .expect("single-producer command ring had free space");

        self.inflight_requests
            .start(request_id, client_order_id, RequestKind::Place);
        let mut order = order;
        order.waiting_place = Some(request_id);
        self.orders.insert(client_order_id, order);
        info!("queued place for order {client_order_id}, request_id={request_id}");
        Ok(request_id)
    }

    /// Validates and enqueues a `Cancel` command for a known in-flight order.
    pub fn cancel(
        &mut self,
        client_order_id: ClientOrderId,
    ) -> Result<RequestId, OrderCommandError> {
        let request_id = get_current_timestamp_nanoseconds();
        let Some((instrument, waiting_cancel)) = self
            .orders
            .get(&client_order_id)
            .map(|order| (order.instrument, order.waiting_cancel.is_some()))
        else {
            return Err(OrderCommandError::PreCheckRejection(
                PreCheckRejection::CancelRejected {
                    request_id,
                    reason: PreCheckCancelRejectionReason::OrderNotFound,
                },
            ));
        };
        if waiting_cancel {
            return Err(OrderCommandError::PreCheckRejection(
                PreCheckRejection::CancelRejected {
                    request_id,
                    reason: PreCheckCancelRejectionReason::CancelAlreadyInFlight,
                },
            ));
        }
        let Some(rule) = self.instrument_rules.get(&instrument) else {
            return Err(OrderCommandError::MissingInstrumentRule { instrument });
        };
        let (venue_market_key, exchange_symbol) = self.resolve_ready_market(instrument, rule)?;
        if self.command_sender.is_full() {
            return Err(OrderCommandError::CommandQueueFull);
        }
        if let Err(retry_after) = self
            .rate_limiters
            .try_acquire(venue_market_key, RequestKind::Cancel)
        {
            return Err(OrderCommandError::PreCheckRejection(
                PreCheckRejection::CancelRejected {
                    request_id,
                    reason: PreCheckCancelRejectionReason::RateLimitExceeds { retry_after },
                },
            ));
        }

        let command = OrderCommand::Cancel(CancelOrderCommand {
            request_id,
            client_order_id,
            venue_market_key,
            exchange_symbol,
        });
        self.command_sender
            .try_send(command)
            .expect("single-producer command ring had free space");

        self.inflight_requests
            .start(request_id, client_order_id, RequestKind::Cancel);
        self.orders
            .get_mut(&client_order_id)
            .expect("the order was checked above")
            .cancel(request_id);
        info!("queued cancel for order {client_order_id}, request_id={request_id}");
        Ok(request_id)
    }

    /// Resolves the fixed exchange symbol and checks that the market's order-entry link is ready.
    fn resolve_ready_market(
        &self,
        instrument: Instrument,
        rule: &InstrumentRule,
    ) -> Result<(VenueMarketKey, ExchangeSymbol), OrderCommandError> {
        let Ok(exchange_symbol) = ExchangeSymbol::new(&rule.exchange_symbol) else {
            return Err(OrderCommandError::InvalidExchangeSymbol {
                instrument,
                symbol: rule.exchange_symbol.clone(),
            });
        };
        let venue_market_key = VenueMarketKey::of(instrument);
        if !self.ready_markets.contains(&venue_market_key) {
            return Err(OrderCommandError::NoOrderEntryConnection { instrument });
        }
        Ok((venue_market_key, exchange_symbol))
    }

    /// Amend is part of the strategy-facing interface; venue request mapping lands with response
    /// parsing.
    pub fn amend(
        &mut self,
        _client_order_id: ClientOrderId,
        _price: Decimal,
        _size: Decimal,
    ) -> Result<RequestId, OrderCommandError> {
        Err(OrderCommandError::AmendNotImplemented)
    }

    /// Updates whether Core 2's order-entry link for `venue_market_key` is ready to accept commands.
    pub(crate) fn on_order_entry_status(&mut self, venue_market_key: VenueMarketKey, ready: bool) {
        let exchange = venue_market_key.exchange;
        let underlying_type = venue_market_key.underlying_type;
        if ready {
            assert!(
                self.rate_limiters.contains(venue_market_key),
                "order entry became ready for {exchange:?} {underlying_type:?} without a configured rate limiter"
            );
            self.ready_markets.insert(venue_market_key);
            info!("order entry ready for {exchange:?} {underlying_type:?}");
        } else {
            self.ready_markets.remove(&venue_market_key);
            warn!("order entry unavailable for {exchange:?} {underlying_type:?}");
        }
    }

    /// Records that Core 2 handed `request_id` to the WebSocket transport (`PendingSent -> PendingAck`).
    pub(crate) fn on_command_sent(&mut self, request_id: RequestId) {
        if self.inflight_requests.status(request_id) == Some(RequestStatus::PendingSent) {
            self.inflight_requests.mark_sent(request_id);
        } else {
            warn!("received late or unexpected CommandSent for request {request_id}");
        }
    }

    /// Rolls back a command that Core 2 popped after its socket had already closed (zero bytes sent).
    pub(crate) fn on_command_not_sent(&mut self, request_id: RequestId) -> Option<OrderEvent> {
        let record = self.inflight_requests.get(request_id)?;
        let client_order_id = record.client_order_id;
        let kind = record.kind;
        self.inflight_requests.abort(request_id);
        let order = match kind {
            RequestKind::Place => {
                let mut order = self.orders.remove(&client_order_id)?;
                order.waiting_place = None;
                order.status = OrderStatus::Rejected;
                warn!(
                    "place command {request_id} for order {client_order_id} was not sent because the connection closed"
                );
                order
            }
            RequestKind::Cancel => {
                let order = self.orders.get_mut(&client_order_id)?;
                if order.waiting_cancel == Some(request_id) {
                    order.waiting_cancel = None;
                }
                warn!(
                    "cancel command {request_id} for order {client_order_id} was not sent because the connection closed; cancel can be retried"
                );
                order.clone()
            }
            RequestKind::Amend => {
                let order = self.orders.get_mut(&client_order_id)?;
                if order.waiting_amend == Some(request_id) {
                    order.waiting_amend = None;
                }
                order.clone()
            }
        };
        Some(OrderEvent {
            order,
            kind: OrderEventKind::CommandNotSent { request_id, kind },
        })
    }

    /// Applies one normalized exchange report, cleans up completed requests and terminal orders,
    /// and returns the post-transition `OrderEvent` to notify `Strategy::on_order_event`.
    pub fn on_order_update(&mut self, update: OrderUpdate) -> Option<OrderEvent> {
        let client_order_id = update.client_order_id;
        if let Some(request_id) = update.request_id_option
            && matches!(
                update.exchange_report,
                ExchangeReport::PlaceAcked
                    | ExchangeReport::AmendAcked
                    | ExchangeReport::CancelAcked
            )
            && self.inflight_requests.status(request_id) == Some(RequestStatus::PendingAck)
        {
            self.inflight_requests.acknowledge(request_id);
        }

        let Some(order) = self.orders.get_mut(&client_order_id) else {
            let report = update.exchange_report;
            warn!("received late order update {report:?} for unknown order {client_order_id}");
            return None;
        };

        if let Some(order_id) = update.order_id_option {
            order.order_id = Some(order_id);
        }
        let previous_waiting_place = order.waiting_place;
        let previous_waiting_amend = order.waiting_amend;
        let previous_waiting_cancel = order.waiting_cancel;

        order.on_exchange_report(update.exchange_report);

        let is_terminal = order.status.is_terminal();
        // Clear the requests whose waiting pointers the report cleared, and on a terminal order
        // every remaining request too, so the request table never leaks orphaned entries.
        let waiting_before = [
            previous_waiting_place,
            previous_waiting_amend,
            previous_waiting_cancel,
        ];
        let waiting_after = [
            order.waiting_place,
            order.waiting_amend,
            order.waiting_cancel,
        ];
        for (request_before_option, request_after_option) in
            waiting_before.into_iter().zip(waiting_after)
        {
            if let Some(request_id) = request_before_option
                && (is_terminal || request_after_option.is_none())
                && self.inflight_requests.status(request_id).is_some()
            {
                self.inflight_requests.complete(request_id);
            }
        }

        let snapshot = if is_terminal {
            self.orders
                .remove(&client_order_id)
                .expect("the order was borrowed above")
        } else {
            order.clone()
        };

        Some(OrderEvent {
            order: snapshot,
            kind: OrderEventKind::Exchange(update.exchange_report),
        })
    }
}

fn order_command_error_pre_check_place(
    request_id: RequestId,
    reason: PreCheckPlaceRejectionReason,
) -> OrderCommandError {
    OrderCommandError::PreCheckRejection(PreCheckRejection::PlaceRejected { request_id, reason })
}

fn new_order_pre_check(
    order: &Order,
    rule: &InstrumentRule,
) -> Option<PreCheckPlaceRejectionReason> {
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
    if rule.quantity_step > Decimal::ZERO && !(order.size % rule.quantity_step).is_zero() {
        return Some(PreCheckPlaceRejectionReason::InvalidQuantityStep);
    }
    if order.size < rule.minimum_quantity {
        return Some(PreCheckPlaceRejectionReason::BelowMinimumQuantity);
    }
    if order.order_type == OrderType::Limit {
        if rule.price_step > Decimal::ZERO && !(order.price % rule.price_step).is_zero() {
            return Some(PreCheckPlaceRejectionReason::InvalidPriceStep);
        }
        if order.price * order.size < rule.minimum_notional_size {
            return Some(PreCheckPlaceRejectionReason::BelowMinimumNotional);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;
    use std::time::{Duration, Instant};

    use rust_decimal::dec;

    use super::*;
    use crate::order::CancelOrigin;
    use crate::order_rate_limit::{BucketCost, MarketOrderRateLimiter};
    use crate::spsc::{SpscReceiver, spsc_channel};
    use leyline::rate_limit::{FixedWindow, RequestWeight};
    use leyline::testing::test_instrument;
    use leyline::types::{Currency, Exchange, Side, UnderlyingType};

    const TEST_WINDOW: Duration = Duration::from_secs(10);

    fn weight(value: u32) -> RequestWeight {
        RequestWeight::new(value).expect("test weight is nonzero")
    }

    fn generous_rate_limiters(instrument: Instrument) -> OrderRateLimiters {
        let market = VenueMarketKey::of(instrument);
        let start = Instant::now();
        let limiter = MarketOrderRateLimiter::new(
            vec![FixedWindow::with_next_reset(
                weight(1000),
                TEST_WINDOW,
                start + TEST_WINDOW,
            )],
            vec![BucketCost {
                bucket_index: 0,
                weight: weight(1),
            }],
            vec![BucketCost {
                bucket_index: 0,
                weight: weight(1),
            }],
            vec![BucketCost {
                bucket_index: 0,
                weight: weight(1),
            }],
        );
        OrderRateLimiters::new(HashMap::from([(market, limiter)]))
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

    fn client_id(text: &str) -> ClientOrderId {
        ClientOrderId::new(text).expect("valid client order id")
    }

    fn limit_order(instrument: Instrument, id: &str) -> Order {
        Order {
            client_order_id: client_id(id),
            desired_state: DesiredState::Live,
            filled_size: dec!(0),
            instrument,
            order_id: None,
            order_type: OrderType::Limit,
            post_only: false,
            price: dec!(100.00),
            reduce_only: false,
            side: Side::Buy,
            size: dec!(0.100),
            status: OrderStatus::New,
            waiting_amend: None,
            waiting_cancel: None,
            waiting_place: None,
        }
    }

    fn ready_manager(capacity: usize) -> (OrderManager, SpscReceiver<OrderCommand>, Instrument) {
        let target_instrument = instrument();
        let (sender, receiver) = spsc_channel(capacity);
        let rules = InstrumentRules::from([(target_instrument, rule())]);
        let mut manager =
            OrderManager::new(sender, rules, generous_rate_limiters(target_instrument));
        manager.on_order_entry_status(VenueMarketKey::of(target_instrument), true);
        (manager, receiver, target_instrument)
    }

    #[test]
    fn place_without_ready_market_or_rule_leaves_no_state() {
        let target_instrument = instrument();
        let (sender, mut receiver) = spsc_channel(4);
        let mut manager = OrderManager::new(
            sender,
            InstrumentRules::new(),
            generous_rate_limiters(target_instrument),
        );
        assert!(!manager.is_market_ready(VenueMarketKey::of(target_instrument)));
        assert!(manager.instrument_rule(target_instrument).is_none());

        assert!(matches!(
            manager.place(limit_order(target_instrument, "1")),
            Err(OrderCommandError::MissingInstrumentRule { .. })
        ));
        manager.update_instrument_rules(InstrumentRules::from([(target_instrument, rule())]));
        assert!(manager.instrument_rule(target_instrument).is_some());

        assert!(matches!(
            manager.place(limit_order(target_instrument, "1")),
            Err(OrderCommandError::NoOrderEntryConnection { .. })
        ));
        assert!(manager.in_flight_orders().is_empty());
        assert_eq!(None, receiver.try_recv());

        assert!(matches!(
            manager.cancel(client_id("missing")),
            Err(OrderCommandError::PreCheckRejection(
                PreCheckRejection::CancelRejected {
                    reason: PreCheckCancelRejectionReason::OrderNotFound,
                    ..
                }
            ))
        ));
        assert_eq!(
            Err(OrderCommandError::AmendNotImplemented),
            manager.amend(client_id("missing"), dec!(100), dec!(1))
        );
    }

    #[test]
    fn place_validates_order_fields_and_instrument_rules() {
        let (mut manager, _receiver, target_instrument) = ready_manager(8);

        let mut bad_status = limit_order(target_instrument, "bad-status");
        bad_status.status = OrderStatus::Live;
        assert!(matches!(
            manager.place(bad_status),
            Err(OrderCommandError::PreCheckRejection(
                PreCheckRejection::PlaceRejected {
                    reason: PreCheckPlaceRejectionReason::StatusNotNew,
                    ..
                }
            ))
        ));

        let mut bad_price_step = limit_order(target_instrument, "bad-tick");
        bad_price_step.price = dec!(100.005);
        assert!(matches!(
            manager.place(bad_price_step),
            Err(OrderCommandError::PreCheckRejection(
                PreCheckRejection::PlaceRejected {
                    reason: PreCheckPlaceRejectionReason::InvalidPriceStep,
                    ..
                }
            ))
        ));

        let mut bad_quantity_step = limit_order(target_instrument, "bad-lot");
        bad_quantity_step.size = dec!(0.1005);
        assert!(matches!(
            manager.place(bad_quantity_step),
            Err(OrderCommandError::PreCheckRejection(
                PreCheckRejection::PlaceRejected {
                    reason: PreCheckPlaceRejectionReason::InvalidQuantityStep,
                    ..
                }
            ))
        ));

        let mut below_minimum_quantity = limit_order(target_instrument, "small-qty");
        below_minimum_quantity.size = dec!(0.000);
        assert!(matches!(
            manager.place(below_minimum_quantity),
            Err(OrderCommandError::PreCheckRejection(
                PreCheckRejection::PlaceRejected {
                    reason: PreCheckPlaceRejectionReason::NonPositiveSize,
                    ..
                }
            ))
        ));

        let mut below_min_lot = limit_order(target_instrument, "below-min-lot");
        let mut strict_rule = rule();
        strict_rule.minimum_quantity = dec!(0.010);
        manager.update_instrument_rules(InstrumentRules::from([(target_instrument, strict_rule)]));
        below_min_lot.size = dec!(0.005);
        assert!(matches!(
            manager.place(below_min_lot),
            Err(OrderCommandError::PreCheckRejection(
                PreCheckRejection::PlaceRejected {
                    reason: PreCheckPlaceRejectionReason::BelowMinimumQuantity,
                    ..
                }
            ))
        ));

        manager.update_instrument_rules(InstrumentRules::from([(target_instrument, rule())]));
        let mut below_notional = limit_order(target_instrument, "small-notional");
        below_notional.price = dec!(10.00);
        below_notional.size = dec!(0.100);
        assert!(matches!(
            manager.place(below_notional),
            Err(OrderCommandError::PreCheckRejection(
                PreCheckRejection::PlaceRejected {
                    reason: PreCheckPlaceRejectionReason::BelowMinimumNotional,
                    ..
                }
            ))
        ));
    }

    #[test]
    fn place_cancel_command_not_sent_rollback_and_terminal_cleanup_work() {
        let (mut manager, mut receiver, target_instrument) = ready_manager(4);

        let place_request_id = manager
            .place(limit_order(target_instrument, "order-1"))
            .expect("place succeeds");
        assert!(matches!(receiver.try_recv(), Some(OrderCommand::Place(_))));
        assert!(matches!(
            manager.place(limit_order(target_instrument, "order-1")),
            Err(OrderCommandError::PreCheckRejection(
                PreCheckRejection::PlaceRejected {
                    reason: PreCheckPlaceRejectionReason::DuplicateClientOrderId,
                    ..
                }
            ))
        ));

        manager.on_command_sent(place_request_id);
        assert_eq!(
            Some(RequestStatus::PendingAck),
            manager.inflight_requests.status(place_request_id)
        );

        let cancel_request_id = manager
            .cancel(client_id("order-1"))
            .expect("cancel is queued");
        assert!(matches!(receiver.try_recv(), Some(OrderCommand::Cancel(_))));
        assert!(matches!(
            manager.cancel(client_id("order-1")),
            Err(OrderCommandError::PreCheckRejection(
                PreCheckRejection::CancelRejected {
                    reason: PreCheckCancelRejectionReason::CancelAlreadyInFlight,
                    ..
                }
            ))
        ));

        // Simulate Core 2 reporting that the cancel never hit the socket because it closed first.
        let cancel_rollback_event = manager
            .on_command_not_sent(cancel_request_id)
            .expect("rollback emits an event");
        assert!(matches!(
            cancel_rollback_event.kind,
            OrderEventKind::CommandNotSent {
                kind: RequestKind::Cancel,
                ..
            }
        ));
        assert_eq!(
            None,
            manager.in_flight_orders()[&client_id("order-1")].waiting_cancel,
            "the order is no longer stuck with a dead waiting_cancel"
        );

        // Once reconnected, cancel can be retried cleanly!
        let second_cancel_request_id = manager
            .cancel(client_id("order-1"))
            .expect("cancel retry succeeds after CommandNotSent");
        manager.on_command_sent(second_cancel_request_id);

        // Exchange reports the order filled before the cancel took effect: terminal cleanup removes
        // BOTH the order and any leftover in-flight cancel request.
        let fill_event = manager
            .on_order_update(OrderUpdate {
                instrument: target_instrument,
                client_order_id: client_id("order-1"),
                order_id_option: Some("exch-99".to_owned()),
                request_id_option: None,
                exchange_report: ExchangeReport::OrderFilled,
            })
            .expect("fill update produces an OrderEvent");
        assert_eq!(OrderStatus::Filled, fill_event.order.status);
        assert_eq!(Some("exch-99".to_owned()), fill_event.order.order_id);
        assert!(manager.in_flight_orders().is_empty());
        assert_eq!(None, manager.inflight_requests.status(place_request_id));
        assert_eq!(
            None,
            manager.inflight_requests.status(second_cancel_request_id)
        );

        // Late duplicate report for the already-removed order only warns and emits no event.
        assert_eq!(
            None,
            manager.on_order_update(OrderUpdate {
                instrument: target_instrument,
                client_order_id: client_id("order-1"),
                order_id_option: None,
                request_id_option: None,
                exchange_report: ExchangeReport::Placed,
            })
        );
    }

    #[test]
    fn unsent_place_rollback_removes_the_new_order_and_full_queue_is_refused() {
        let (mut manager, _receiver, target_instrument) = ready_manager(2);
        let first_request_id = manager
            .place(limit_order(target_instrument, "order-a"))
            .expect("first order fits");
        let _second_request_id = manager
            .place(limit_order(target_instrument, "order-b"))
            .expect("second order fills capacity 2");
        assert_eq!(
            Err(OrderCommandError::CommandQueueFull),
            manager.place(limit_order(target_instrument, "order-c"))
        );

        let event = manager
            .on_command_not_sent(first_request_id)
            .expect("unsent place rollback emits an OrderEvent");
        assert_eq!(OrderStatus::Rejected, event.order.status);
        assert!(
            !manager
                .in_flight_orders()
                .contains_key(&client_id("order-a"))
        );

        manager.on_order_entry_status(VenueMarketKey::of(target_instrument), false);
        assert!(!manager.is_market_ready(VenueMarketKey::of(target_instrument)));
    }

    #[test]
    fn ack_non_terminal_placed_and_remaining_precheck_branches_are_covered() {
        let (mut manager, _receiver, target_instrument) = ready_manager(8);

        for mutate in [
            |order: &mut Order| order.desired_state = DesiredState::Canceled,
            |order: &mut Order| order.order_id = Some("already".to_owned()),
            |order: &mut Order| order.filled_size = dec!(0.01),
            |order: &mut Order| order.waiting_place = Some(NonZeroU64::new(1).expect("nonzero")),
            |order: &mut Order| order.price = Decimal::ZERO,
        ] {
            let mut invalid = limit_order(target_instrument, "bad");
            mutate(&mut invalid);
            assert!(matches!(
                manager.place(invalid),
                Err(OrderCommandError::PreCheckRejection(_))
            ));
        }

        let mut oversized_symbol_rule = rule();
        oversized_symbol_rule.exchange_symbol = "S".repeat(40);
        manager.update_instrument_rules(InstrumentRules::from([(
            target_instrument,
            oversized_symbol_rule,
        )]));
        assert!(matches!(
            manager.place(limit_order(target_instrument, "oversized")),
            Err(OrderCommandError::InvalidExchangeSymbol { .. })
        ));

        manager.update_instrument_rules(InstrumentRules::from([(target_instrument, rule())]));
        let place_request_id = manager
            .place(limit_order(target_instrument, "live-1"))
            .expect("place queued");
        manager.on_command_sent(place_request_id);

        // PlaceAcked advances request to AckReceived while keeping order New.
        let ack_event = manager
            .on_order_update(OrderUpdate {
                instrument: target_instrument,
                client_order_id: client_id("live-1"),
                order_id_option: Some("ex-1".to_owned()),
                request_id_option: Some(place_request_id),
                exchange_report: ExchangeReport::PlaceAcked,
            })
            .expect("ack produces event");
        assert_eq!(OrderStatus::New, ack_event.order.status);
        assert_eq!(
            Some(RequestStatus::AckReceived),
            manager.inflight_requests.status(place_request_id)
        );

        // Placed transitions New -> Live (non-terminal, stays in `in_flight_orders`) and completes place request.
        let placed_event = manager
            .on_order_update(OrderUpdate {
                instrument: target_instrument,
                client_order_id: client_id("live-1"),
                order_id_option: None,
                request_id_option: None,
                exchange_report: ExchangeReport::Placed,
            })
            .expect("placed produces event");
        assert_eq!(OrderStatus::Live, placed_event.order.status);
        assert!(
            manager
                .in_flight_orders()
                .contains_key(&client_id("live-1"))
        );
        assert_eq!(None, manager.inflight_requests.status(place_request_id));

        let cancel_request_id = manager.cancel(client_id("live-1")).expect("cancel queued");
        manager.on_command_sent(cancel_request_id);
        let canceled_event = manager
            .on_order_update(OrderUpdate {
                instrument: target_instrument,
                client_order_id: client_id("live-1"),
                order_id_option: None,
                request_id_option: Some(cancel_request_id),
                exchange_report: ExchangeReport::Canceled {
                    origin: CancelOrigin::Request,
                },
            })
            .expect("canceled produces event");
        assert_eq!(OrderStatus::Canceled, canceled_event.order.status);
        assert!(manager.in_flight_orders().is_empty());
        assert_eq!(None, manager.inflight_requests.status(cancel_request_id));
    }

    #[test]
    fn rate_limit_rejects_with_retry_after_preserves_cancel_and_never_charges_failed_prechecks() {
        let target_instrument = instrument();
        let market = VenueMarketKey::of(target_instrument);
        let start = Instant::now();
        let place_reset = start + TEST_WINDOW;
        let cancel_reset = start + Duration::from_secs(60);
        // Bucket 0 (ORDERS): capacity 2 (documented 3 -> 95% = 2), Place only.
        // Bucket 1 (REQUEST_WEIGHT): capacity 1 (documented 1 -> 95% = 1), Cancel only.
        let limiter = MarketOrderRateLimiter::new(
            vec![
                FixedWindow::with_next_reset(weight(3), TEST_WINDOW, place_reset),
                FixedWindow::with_next_reset(weight(1), Duration::from_secs(60), cancel_reset),
            ],
            vec![BucketCost {
                bucket_index: 0,
                weight: weight(1),
            }],
            vec![BucketCost {
                bucket_index: 0,
                weight: weight(1),
            }],
            vec![BucketCost {
                bucket_index: 1,
                weight: weight(1),
            }],
        );
        let (sender, mut receiver) = spsc_channel(2);
        let rules = InstrumentRules::from([(target_instrument, rule())]);
        let mut manager = OrderManager::new(
            sender,
            rules,
            OrderRateLimiters::new(HashMap::from([(market, limiter)])),
        );

        // Offline market rejection must not spend quota.
        assert!(matches!(
            manager.place(limit_order(target_instrument, "offline")),
            Err(OrderCommandError::NoOrderEntryConnection { .. })
        ));
        manager.on_order_entry_status(market, true);

        // Invalid price step must not spend quota.
        let mut invalid = limit_order(target_instrument, "invalid-tick");
        invalid.price = dec!(100.005);
        assert!(matches!(
            manager.place(invalid),
            Err(OrderCommandError::PreCheckRejection(
                PreCheckRejection::PlaceRejected {
                    reason: PreCheckPlaceRejectionReason::InvalidPriceStep,
                    ..
                }
            ))
        ));

        // Fill the 2-slot SPSC queue (spending 2/2 Place quota).
        manager
            .place(limit_order(target_instrument, "order-1"))
            .expect("first place fits");
        manager
            .place(limit_order(target_instrument, "order-2"))
            .expect("second place fits");

        // Full queue returns CommandQueueFull before consulting the rate limiter.
        assert_eq!(
            Err(OrderCommandError::CommandQueueFull),
            manager.place(limit_order(target_instrument, "order-full"))
        );
        // Drain one slot so the next Place reaches the rate limiter.
        assert!(receiver.try_recv().is_some());

        // Third place hits RateLimitExceeds with exact retry_after and leaves zero residual state.
        let place_error = manager
            .place(limit_order(target_instrument, "order-3"))
            .expect_err("place quota exhausted");
        assert!(matches!(
            place_error,
            OrderCommandError::PreCheckRejection(PreCheckRejection::PlaceRejected {
                reason: PreCheckPlaceRejectionReason::RateLimitExceeds { retry_after },
                ..
            }) if retry_after == place_reset
        ));
        assert!(
            !manager
                .in_flight_orders()
                .contains_key(&client_id("order-3"))
        );

        // While Place is rate-limited, Cancel on an in-flight order STILL succeeds.
        manager
            .cancel(client_id("order-1"))
            .expect("cancel uses its separate bucket");
        assert!(receiver.try_recv().is_some());
        assert!(receiver.try_recv().is_some());

        // Second cancel hits Cancel's bucket and leaves order-2 untouched so it can retry later.
        let cancel_error = manager
            .cancel(client_id("order-2"))
            .expect_err("cancel quota exhausted");
        assert!(matches!(
            cancel_error,
            OrderCommandError::PreCheckRejection(PreCheckRejection::CancelRejected {
                reason: PreCheckCancelRejectionReason::RateLimitExceeds { retry_after },
                ..
            }) if retry_after == cancel_reset
        ));
        assert_eq!(
            None,
            manager.in_flight_orders()[&client_id("order-2")].waiting_cancel
        );
        assert_eq!(
            DesiredState::Live,
            manager.in_flight_orders()[&client_id("order-2")].desired_state
        );
    }

    #[test]
    #[should_panic(expected = "without a configured rate limiter")]
    fn ready_market_without_configured_rate_limiter_panics() {
        let target_instrument = instrument();
        let (sender, _receiver) = spsc_channel(4);
        let mut manager =
            OrderManager::new(sender, InstrumentRules::new(), OrderRateLimiters::default());
        manager.on_order_entry_status(VenueMarketKey::of(target_instrument), true);
    }
}
