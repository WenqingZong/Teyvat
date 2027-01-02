//! The state machine for one order.
//!
//! The OrderManager owns request correlation, the in-flight request map and all I/O. It feeds this
//! order only its own pre-check rejections and normalized exchange reports.

use std::fmt::{Debug, Display, Formatter, Result as FormatResult};
use std::num::NonZeroU64;
use std::ops::Deref;
use std::str::{FromStr, from_utf8};
use std::time::Instant;

use rust_decimal::Decimal;
use tracing::warn;

use layline::types::{Instrument, Side};

/// Maximum length of a venue client order id (Binance and OKX allow up to 36 ASCII characters).
pub const MAX_CLIENT_ORDER_ID_LENGTH: usize = 36;

/// Identifies an order at the exchange. The exchange assigns it only after accepting the order.
pub type OrderId = String;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ClientOrderIdError {
    #[error("client order id must not be empty")]
    Empty,
    #[error("client order id length {length} exceeds {MAX_CLIENT_ORDER_ID_LENGTH}")]
    TooLong { length: usize },
    #[error(
        "client order id contains invalid character; only ASCII alphanumeric, '-' and '_' are allowed"
    )]
    InvalidCharacter,
}

/// Fixed-capacity stack-allocated client order identifier (`Copy`, zero heap allocation).
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct ClientOrderId {
    bytes: [u8; MAX_CLIENT_ORDER_ID_LENGTH],
    length: u8,
}

impl ClientOrderId {
    pub fn new(text: &str) -> Result<Self, ClientOrderIdError> {
        let raw = text.as_bytes();
        if raw.is_empty() {
            return Err(ClientOrderIdError::Empty);
        }
        if raw.len() > MAX_CLIENT_ORDER_ID_LENGTH {
            return Err(ClientOrderIdError::TooLong { length: raw.len() });
        }
        if !raw
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || *byte == b'-' || *byte == b'_')
        {
            return Err(ClientOrderIdError::InvalidCharacter);
        }
        let mut bytes = [0u8; MAX_CLIENT_ORDER_ID_LENGTH];
        bytes[..raw.len()].copy_from_slice(raw);
        Ok(Self {
            bytes,
            length: raw.len() as u8,
        })
    }

    /// Formats a nanosecond timestamp directly onto the stack without heap allocation.
    pub fn from_nanoseconds(timestamp_nanoseconds: NonZeroU64) -> Self {
        let mut value = timestamp_nanoseconds.get();
        let mut reversed = [0u8; 20];
        let mut start = reversed.len();
        while value > 0 {
            start -= 1;
            reversed[start] = b'0' + (value % 10) as u8;
            value /= 10;
        }
        let mut bytes = [0u8; MAX_CLIENT_ORDER_ID_LENGTH];
        let digit_count = reversed.len() - start;
        bytes[..digit_count].copy_from_slice(&reversed[start..]);
        Self {
            bytes,
            length: digit_count as u8,
        }
    }

    pub fn as_str(&self) -> &str {
        from_utf8(&self.bytes[..usize::from(self.length)])
            .expect("ClientOrderId validates ASCII bytes on construction")
    }
}

impl Deref for ClientOrderId {
    type Target = str;

    fn deref(&self) -> &str {
        self.as_str()
    }
}

impl Display for ClientOrderId {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FormatResult {
        formatter.write_str(self.as_str())
    }
}

impl Debug for ClientOrderId {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FormatResult {
        Debug::fmt(self.as_str(), formatter)
    }
}

impl FromStr for ClientOrderId {
    type Err = ClientOrderIdError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::new(value)
    }
}

impl From<NonZeroU64> for ClientOrderId {
    fn from(timestamp_nanoseconds: NonZeroU64) -> Self {
        Self::from_nanoseconds(timestamp_nanoseconds)
    }
}

/// Identifies one request from this strategy. The OrderManager assigns the non-zero id.
pub type RequestId = NonZeroU64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderStatus {
    New,
    Live,
    Rejected,
    Canceled,
    Filled,
}

impl OrderStatus {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Rejected | Self::Canceled | Self::Filled)
    }
}

/// What the strategy still wants this order to be. Only these two values are valid desires.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DesiredState {
    Live,
    Canceled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderType {
    Limit,
    Market,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PreCheckPlaceRejectionReason {
    RateLimitExceeds { retry_after: Instant },
    DuplicateClientOrderId,
    StatusNotNew,
    DesiredStateNotLive,
    OrderIdAlreadyPresent,
    FilledSizeNotZero,
    WaitingRequestPresent,
    NonPositiveSize,
    NonPositiveLimitPrice,
    InvalidPriceStep,
    InvalidQuantityStep,
    BelowMinimumQuantity,
    BelowMinimumNotional,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PreCheckAmendRejectionReason {
    RateLimitExceeds { retry_after: Instant },
    OrderNotFound,
    AmendAlreadyInFlight,
    OrderCanceling,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PreCheckCancelRejectionReason {
    RateLimitExceeds { retry_after: Instant },
    OrderNotFound,
    CancelAlreadyInFlight,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PreCheckRejection {
    PlaceRejected {
        request_id: RequestId,
        reason: PreCheckPlaceRejectionReason,
    },
    AmendRejected {
        request_id: RequestId,
        reason: PreCheckAmendRejectionReason,
    },
    CancelRejected {
        request_id: RequestId,
        reason: PreCheckCancelRejectionReason,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelOrigin {
    /// The exchange canceled the order without being asked by our cancel request.
    Exchange,
    /// The final answer to our cancel request.
    Request,
}

/// The normalized exchange reports that can change order state. Acks are consumed by the
/// OrderManager because they only advance request state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExchangeReport {
    PlaceAcked,
    PlaceRejected,
    Placed,
    /// The cumulative quantity filled so far, as reported by the exchange.
    OrderNewFill {
        filled_size: Decimal,
    },
    OrderFilled,
    AmendAcked,
    AmendRejected,
    Amended,
    CancelAcked,
    CancelRejected,
    Canceled {
        origin: CancelOrigin,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Order {
    pub client_order_id: ClientOrderId,
    pub desired_state: DesiredState,
    pub filled_size: Decimal,
    pub instrument: Instrument,
    /// order id is provided by exchange.
    pub order_id: Option<OrderId>,
    pub order_type: OrderType,
    pub post_only: bool,
    pub price: Decimal,
    pub reduce_only: bool,
    pub side: Side,
    pub size: Decimal,
    pub status: OrderStatus,
    pub waiting_amend: Option<RequestId>,
    pub waiting_cancel: Option<RequestId>,
    pub waiting_place: Option<RequestId>,
}

impl Order {
    /// Records a new amend request. The OrderManager has already checked that an amend is allowed.
    pub fn amend(&mut self, request_id: RequestId) {
        if self.status.is_terminal() {
            self.unexpected(
                &"Amend",
                "the order is terminal, so no strategy command may change it",
            );
        }
        self.waiting_amend = Some(request_id);
    }

    /// Records a new cancel request after the OrderManager decided that one must be sent.
    pub fn cancel(&mut self, request_id: RequestId) {
        if self.status.is_terminal() {
            self.unexpected(
                &"Cancel",
                "the order is terminal, so no strategy command may change it",
            );
        }
        self.desired_state = DesiredState::Canceled;
        self.waiting_cancel = Some(request_id);
    }

    /// Withdraws a New order when the OrderManager has confirmed that its place request was never
    /// sent, no other request is in flight, and the place request is not yet in `waiting_place`.
    pub fn cancel_before_place_sent(&mut self) {
        if self.status != OrderStatus::New {
            self.unexpected(
                &"Cancel before the place request was sent",
                "only a New order can withdraw an unsent place request",
            );
        }
        if self.waiting_place.is_some() {
            self.unexpected(
                &"Cancel before the place request was sent",
                "an unsent place request must not be recorded in waiting_place",
            );
        }
        self.desired_state = DesiredState::Canceled;
        self.status = OrderStatus::Canceled;
    }

    /// Applies a pre-check rejection for a request that is not yet recorded in a waiting pointer.
    pub fn on_pre_check_rejection(&mut self, rejection: &PreCheckRejection) {
        if self.status.is_terminal() {
            self.unexpected(
                rejection,
                "a pre-check rejection cannot refer to a terminal order",
            );
        }
        match rejection {
            PreCheckRejection::PlaceRejected { .. } => {
                if self.status != OrderStatus::New {
                    self.unexpected(
                        rejection,
                        "a place request can be pre-check rejected only while the order is New",
                    );
                }
                if self.waiting_place.is_some() {
                    self.unexpected(
                        rejection,
                        "a place request can be pre-check rejected only before it is recorded in waiting_place",
                    );
                }
                self.status = OrderStatus::Rejected;
            }
            PreCheckRejection::AmendRejected { .. } => {
                if self.waiting_amend.is_some() {
                    self.unexpected(
                        rejection,
                        "an amend request can be pre-check rejected only before it is recorded in waiting_amend",
                    );
                }
            }
            PreCheckRejection::CancelRejected { .. } => {
                if self.waiting_cancel.is_some() {
                    self.unexpected(
                        rejection,
                        "a cancel request can be pre-check rejected only before it is recorded in waiting_cancel",
                    );
                }
            }
        }
    }

    /// Applies one normalized exchange report. Acks never change order state.
    pub fn on_exchange_report(&mut self, exchange_report: ExchangeReport) {
        match exchange_report {
            ExchangeReport::PlaceAcked
            | ExchangeReport::AmendAcked
            | ExchangeReport::CancelAcked => {}
            ExchangeReport::PlaceRejected => {
                if self.status != OrderStatus::New {
                    self.unexpected(
                        &exchange_report,
                        "a place request can be rejected only while the order is New",
                    );
                }
                self.waiting_place = None;
                self.status = OrderStatus::Rejected;
            }
            ExchangeReport::Placed => match self.status {
                OrderStatus::New => {
                    self.waiting_place = None;
                    self.status = OrderStatus::Live;
                }
                OrderStatus::Live | OrderStatus::Filled | OrderStatus::Canceled => {
                    self.warn_late(&exchange_report);
                }
                OrderStatus::Rejected => self.unexpected(
                    &exchange_report,
                    "a rejected order cannot later be accepted by the exchange",
                ),
            },
            ExchangeReport::OrderNewFill { filled_size } => {
                if filled_size <= Decimal::ZERO || filled_size > self.size {
                    self.unexpected(
                        &exchange_report,
                        "a fill report must have a positive cumulative filled_size no greater than size",
                    );
                }
                match self.status {
                    OrderStatus::Rejected => {
                        self.unexpected(&exchange_report, "a rejected order cannot have fills")
                    }
                    OrderStatus::Canceled | OrderStatus::Filled => {
                        if filled_size <= self.filled_size {
                            self.warn_late(&exchange_report);
                            return;
                        }
                        self.unexpected(
                            &exchange_report,
                            "a new fill arrived after the order reached a terminal state",
                        );
                    }
                    OrderStatus::New => {
                        if self.filled_size != Decimal::ZERO {
                            self.unexpected(
                                &self.filled_size,
                                "A new fill arrived while order status is New but has a non zero filled_size",
                            );
                        }
                        self.waiting_place = None;
                        self.filled_size = filled_size;
                        if filled_size == self.size {
                            self.status = OrderStatus::Filled;
                        } else {
                            self.status = OrderStatus::Live;
                        }
                    }
                    OrderStatus::Live => {
                        if filled_size <= self.filled_size {
                            self.warn_late(&exchange_report);
                            return;
                        }
                        self.filled_size = filled_size;
                        if filled_size == self.size {
                            self.status = OrderStatus::Filled;
                        }
                    }
                }
            }
            ExchangeReport::OrderFilled => match self.status {
                OrderStatus::Rejected | OrderStatus::Canceled => self.unexpected(
                    &exchange_report,
                    "a rejected or canceled order cannot be fully filled",
                ),
                OrderStatus::Filled => self.warn_late(&exchange_report),
                OrderStatus::New | OrderStatus::Live => {
                    if self.status == OrderStatus::New {
                        self.waiting_place = None;
                    }
                    self.filled_size = self.size;
                    self.status = OrderStatus::Filled;
                }
            },
            ExchangeReport::AmendRejected => {
                self.waiting_amend = None;
                if self.status.is_terminal() {
                    self.warn_late(&exchange_report);
                }
            }
            ExchangeReport::Amended => match self.status {
                OrderStatus::Rejected => self.unexpected(
                    &exchange_report,
                    "a rejected order cannot have a successful amend",
                ),
                OrderStatus::New => {
                    self.waiting_place = None;
                    self.waiting_amend = None;
                    self.status = OrderStatus::Live;
                }
                OrderStatus::Live => self.waiting_amend = None,
                OrderStatus::Canceled | OrderStatus::Filled => {
                    self.waiting_amend = None;
                    self.warn_late(&exchange_report);
                }
            },
            ExchangeReport::CancelRejected => {
                self.waiting_cancel = None;
                if self.status.is_terminal() {
                    self.warn_late(&exchange_report);
                }
            }
            ExchangeReport::Canceled { origin } => {
                if matches!(self.status, OrderStatus::Filled | OrderStatus::Rejected) {
                    self.unexpected(
                        &exchange_report,
                        "an order that was filled or rejected cannot be canceled",
                    );
                }
                if origin == CancelOrigin::Request {
                    self.waiting_cancel = None;
                }
                if self.status == OrderStatus::New {
                    self.waiting_place = None;
                }
                if self.status == OrderStatus::Canceled {
                    self.warn_late(&exchange_report);
                } else {
                    self.status = OrderStatus::Canceled;
                }
            }
        }
    }

    fn warn_late<T: Debug>(&self, input: &T) {
        let client_order_id = &self.client_order_id;
        let status = self.status;
        warn!(
            "late order report {input:?} for client order {client_order_id} in status {status:?}"
        );
    }

    fn unexpected<T: Debug>(&self, input: &T, reason: &str) -> ! {
        let order = self;
        panic!("unexpected order state: {reason}; input={input:?}; order={order:?}");
    }
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::num::NonZeroU64;
    use std::panic::{AssertUnwindSafe, catch_unwind};

    use rust_decimal::dec;

    use super::*;
    use layline::testing::test_instrument;
    use layline::types::{Currency, Exchange, UnderlyingType};

    // Not yet covered (the corresponding OrderManager integration is still pending):
    // - rejecting an exchange report for a request that is still PendingSent;
    // - attributing late acks and duplicate final reports to a completed request attempt;
    // - keeping these waiting pointers and the in-flight request records in sync;
    // - choosing local withdrawal only when the place request is PendingSent and no other request
    //   is in flight;
    // - returning pre-check admission rejections for a second amend or an amend after cancel.

    fn request_id(value: u64) -> RequestId {
        NonZeroU64::new(value).expect("test request ids are nonzero")
    }

    fn new_order() -> Order {
        Order {
            client_order_id: ClientOrderId::new("client-1").expect("test client order id is valid"),
            desired_state: DesiredState::Live,
            filled_size: dec!(0),
            instrument: test_instrument(
                Exchange::Okx,
                Currency::Btc,
                Currency::Usdt,
                UnderlyingType::Perpetual,
            ),
            order_id: None,
            order_type: OrderType::Limit,
            post_only: true,
            price: dec!(100),
            reduce_only: false,
            side: Side::Buy,
            size: dec!(10),
            status: OrderStatus::New,
            waiting_amend: None,
            waiting_cancel: None,
            waiting_place: None,
        }
    }

    fn new_order_with_sent_place() -> Order {
        let mut order = new_order();
        order.waiting_place = Some(request_id(1));
        order
    }

    fn live_order() -> Order {
        let mut order = new_order();
        order.order_id = Some("exchange-order-1".to_owned());
        order.status = OrderStatus::Live;
        order.waiting_place = None;
        order
    }

    fn filled_order() -> Order {
        let mut order = live_order();
        order.filled_size = order.size;
        order.status = OrderStatus::Filled;
        order
    }

    fn canceled_order() -> Order {
        let mut order = live_order();
        order.status = OrderStatus::Canceled;
        order
    }

    fn rejected_order() -> Order {
        let mut order = new_order();
        order.status = OrderStatus::Rejected;
        order
    }

    fn panic_message(payload: Box<dyn Any + Send>) -> String {
        if let Some(message) = payload.downcast_ref::<String>() {
            return message.clone();
        }
        if let Some(message) = payload.downcast_ref::<&str>() {
            return (*message).to_owned();
        }
        panic!("panic payload is neither a String nor a &str");
    }

    fn assert_order_panics_without_change(
        order: &mut Order,
        expected_reason: &str,
        action: impl FnOnce(&mut Order),
    ) {
        let order_before = format!("{order:?}");
        let panic_result = catch_unwind(AssertUnwindSafe(|| action(order)));
        let payload = panic_result.expect_err("the action is expected to panic");
        let message = panic_message(payload);
        assert!(
            message.contains("unexpected order state:"),
            "the panic must explain the unexpected order state, got {message:?}"
        );
        assert!(
            message.contains("input=") && message.contains("order=Order {"),
            "the panic must include the input and order values, got {message:?}"
        );
        assert!(
            message.contains(expected_reason),
            "the panic must contain {expected_reason:?}, got {message:?}"
        );
        assert_eq!(order_before, format!("{order:?}"));
    }

    #[test]
    fn strategy_commands_record_waiting_requests() {
        let mut order = new_order_with_sent_place();
        let amend_request_id = request_id(2);
        order.amend(amend_request_id);
        assert_eq!(Some(amend_request_id), order.waiting_amend);
        assert_eq!(OrderStatus::New, order.status);
        assert_eq!(DesiredState::Live, order.desired_state);

        let cancel_request_id = request_id(3);
        order.cancel(cancel_request_id);
        assert_eq!(Some(cancel_request_id), order.waiting_cancel);
        assert_eq!(Some(amend_request_id), order.waiting_amend);
        assert_eq!(OrderStatus::New, order.status);
        assert_eq!(DesiredState::Canceled, order.desired_state);
    }

    #[test]
    fn terminal_orders_refuse_strategy_commands() {
        for status in [
            OrderStatus::Rejected,
            OrderStatus::Canceled,
            OrderStatus::Filled,
        ] {
            let mut order = filled_order();
            order.status = status;
            assert_order_panics_without_change(
                &mut order,
                "the order is terminal, so no strategy command may change it",
                |order| order.amend(request_id(2)),
            );
            assert_order_panics_without_change(
                &mut order,
                "the order is terminal, so no strategy command may change it",
                |order| order.cancel(request_id(3)),
            );
        }
    }

    #[test]
    fn cancel_before_place_sent_withdraws_a_new_order() {
        let mut order = new_order();
        order.cancel_before_place_sent();
        assert_eq!(OrderStatus::Canceled, order.status);
        assert_eq!(DesiredState::Canceled, order.desired_state);
        assert_eq!(None, order.waiting_place);
        assert_eq!(None, order.waiting_cancel);
        assert_eq!(None, order.waiting_amend);

        let mut order = new_order_with_sent_place();
        assert_order_panics_without_change(
            &mut order,
            "an unsent place request must not be recorded in waiting_place",
            |order| order.cancel_before_place_sent(),
        );

        let mut order = live_order();
        assert_order_panics_without_change(
            &mut order,
            "only a New order can withdraw an unsent place request",
            |order| order.cancel_before_place_sent(),
        );
    }

    #[test]
    fn pre_check_place_rejection_rejects_new_orders() {
        let retry_after = Instant::now();
        let mut order = new_order();
        let rejection = PreCheckRejection::PlaceRejected {
            request_id: request_id(1),
            reason: PreCheckPlaceRejectionReason::RateLimitExceeds { retry_after },
        };
        order.on_pre_check_rejection(&rejection);
        assert_eq!(OrderStatus::Rejected, order.status);
        assert_eq!(None, order.waiting_place);
        assert_eq!(DesiredState::Live, order.desired_state);

        let mut order = new_order_with_sent_place();
        let rejection = PreCheckRejection::PlaceRejected {
            request_id: request_id(2),
            reason: PreCheckPlaceRejectionReason::RateLimitExceeds { retry_after },
        };
        assert_order_panics_without_change(
            &mut order,
            "a place request can be pre-check rejected only before it is recorded in waiting_place",
            |order| order.on_pre_check_rejection(&rejection),
        );

        let mut order = live_order();
        let rejection = PreCheckRejection::PlaceRejected {
            request_id: request_id(2),
            reason: PreCheckPlaceRejectionReason::RateLimitExceeds { retry_after },
        };
        assert_order_panics_without_change(
            &mut order,
            "a place request can be pre-check rejected only while the order is New",
            |order| order.on_pre_check_rejection(&rejection),
        );

        let mut order = rejected_order();
        let rejection = PreCheckRejection::PlaceRejected {
            request_id: request_id(3),
            reason: PreCheckPlaceRejectionReason::RateLimitExceeds { retry_after },
        };
        assert_order_panics_without_change(
            &mut order,
            "a pre-check rejection cannot refer to a terminal order",
            |order| order.on_pre_check_rejection(&rejection),
        );
    }

    #[test]
    fn pre_check_amend_and_cancel_rejections_require_no_waiting_request() {
        let retry_after = Instant::now();
        let mut order = live_order();
        let amendment_rejection = PreCheckRejection::AmendRejected {
            request_id: request_id(2),
            reason: PreCheckAmendRejectionReason::RateLimitExceeds { retry_after },
        };
        order.on_pre_check_rejection(&amendment_rejection);
        assert_eq!(None, order.waiting_amend);
        assert_eq!(None, order.waiting_cancel);
        assert_eq!(OrderStatus::Live, order.status);
        assert_eq!(DesiredState::Live, order.desired_state);

        let cancellation_rejection = PreCheckRejection::CancelRejected {
            request_id: request_id(3),
            reason: PreCheckCancelRejectionReason::RateLimitExceeds { retry_after },
        };
        order.on_pre_check_rejection(&cancellation_rejection);
        assert_eq!(None, order.waiting_amend);
        assert_eq!(None, order.waiting_cancel);
        assert_eq!(OrderStatus::Live, order.status);
        assert_eq!(DesiredState::Live, order.desired_state);

        let mut order = live_order();
        order.waiting_amend = Some(request_id(2));
        let amendment_rejection = PreCheckRejection::AmendRejected {
            request_id: request_id(2),
            reason: PreCheckAmendRejectionReason::RateLimitExceeds { retry_after },
        };
        assert_order_panics_without_change(
            &mut order,
            "an amend request can be pre-check rejected only before it is recorded in waiting_amend",
            |order| order.on_pre_check_rejection(&amendment_rejection),
        );

        let mut order = live_order();
        order.waiting_cancel = Some(request_id(3));
        let cancellation_rejection = PreCheckRejection::CancelRejected {
            request_id: request_id(3),
            reason: PreCheckCancelRejectionReason::RateLimitExceeds { retry_after },
        };
        assert_order_panics_without_change(
            &mut order,
            "a cancel request can be pre-check rejected only before it is recorded in waiting_cancel",
            |order| order.on_pre_check_rejection(&cancellation_rejection),
        );

        let mut order = filled_order();
        let amendment_rejection = PreCheckRejection::AmendRejected {
            request_id: request_id(4),
            reason: PreCheckAmendRejectionReason::RateLimitExceeds { retry_after },
        };
        assert_order_panics_without_change(
            &mut order,
            "a pre-check rejection cannot refer to a terminal order",
            |order| order.on_pre_check_rejection(&amendment_rejection),
        );

        let cancellation_rejection = PreCheckRejection::CancelRejected {
            request_id: request_id(5),
            reason: PreCheckCancelRejectionReason::RateLimitExceeds { retry_after },
        };
        assert_order_panics_without_change(
            &mut order,
            "a pre-check rejection cannot refer to a terminal order",
            |order| order.on_pre_check_rejection(&cancellation_rejection),
        );
    }

    #[test]
    fn acknowledgements_do_not_change_the_order() {
        let mut order = live_order();
        order.waiting_amend = Some(request_id(2));
        order.waiting_cancel = Some(request_id(3));
        let order_before = format!("{order:?}");
        order.on_exchange_report(ExchangeReport::PlaceAcked);
        order.on_exchange_report(ExchangeReport::AmendAcked);
        order.on_exchange_report(ExchangeReport::CancelAcked);
        assert_eq!(order_before, format!("{order:?}"));
    }

    #[test]
    fn place_rejection_rejects_only_new_orders() {
        let mut order = new_order_with_sent_place();
        order.on_exchange_report(ExchangeReport::PlaceRejected);
        assert_eq!(OrderStatus::Rejected, order.status);
        assert_eq!(None, order.waiting_place);
        assert_eq!(DesiredState::Live, order.desired_state);

        let mut order = live_order();
        assert_order_panics_without_change(
            &mut order,
            "a place request can be rejected only while the order is New",
            |order| order.on_exchange_report(ExchangeReport::PlaceRejected),
        );
    }

    #[test]
    fn placed_opens_new_orders_and_ignores_late_reports() {
        let mut order = new_order_with_sent_place();
        order.on_exchange_report(ExchangeReport::Placed);
        assert_eq!(OrderStatus::Live, order.status);
        assert_eq!(None, order.waiting_place);
        assert_eq!(DesiredState::Live, order.desired_state);

        for status in [
            OrderStatus::Live,
            OrderStatus::Canceled,
            OrderStatus::Filled,
        ] {
            let mut order = live_order();
            order.status = status;
            let order_before = format!("{order:?}");
            order.on_exchange_report(ExchangeReport::Placed);
            assert_eq!(order_before, format!("{order:?}"));
        }

        let mut order = rejected_order();
        assert_order_panics_without_change(
            &mut order,
            "a rejected order cannot later be accepted by the exchange",
            |order| order.on_exchange_report(ExchangeReport::Placed),
        );
    }

    #[test]
    fn amended_opens_new_orders_and_closes_the_amend_request() {
        let mut order = new_order_with_sent_place();
        order.waiting_amend = Some(request_id(2));
        order.on_exchange_report(ExchangeReport::Amended);
        assert_eq!(OrderStatus::Live, order.status);
        assert_eq!(None, order.waiting_place);
        assert_eq!(None, order.waiting_amend);
        assert_eq!(DesiredState::Live, order.desired_state);

        let mut order = live_order();
        order.waiting_amend = Some(request_id(3));
        order.on_exchange_report(ExchangeReport::Amended);
        assert_eq!(OrderStatus::Live, order.status);
        assert_eq!(None, order.waiting_amend);

        for status in [OrderStatus::Canceled, OrderStatus::Filled] {
            let mut order = live_order();
            order.status = status;
            order.waiting_amend = Some(request_id(4));
            let desired_state = order.desired_state;
            order.on_exchange_report(ExchangeReport::Amended);
            assert_eq!(status, order.status);
            assert_eq!(None, order.waiting_amend);
            assert_eq!(desired_state, order.desired_state);
        }

        let mut order = rejected_order();
        assert_order_panics_without_change(
            &mut order,
            "a rejected order cannot have a successful amend",
            |order| order.on_exchange_report(ExchangeReport::Amended),
        );
    }

    #[test]
    fn amend_rejection_clears_only_the_amend_request() {
        let mut order = live_order();
        order.waiting_amend = Some(request_id(2));
        order.waiting_cancel = Some(request_id(3));
        order.on_exchange_report(ExchangeReport::AmendRejected);
        assert_eq!(None, order.waiting_amend);
        assert_eq!(Some(request_id(3)), order.waiting_cancel);
        assert_eq!(OrderStatus::Live, order.status);
        assert_eq!(DesiredState::Live, order.desired_state);

        let mut order = filled_order();
        order.waiting_amend = Some(request_id(4));
        order.on_exchange_report(ExchangeReport::AmendRejected);
        assert_eq!(OrderStatus::Filled, order.status);
        assert_eq!(None, order.waiting_amend);
    }

    #[test]
    fn cancel_rejection_clears_only_the_cancel_request() {
        let mut order = live_order();
        order.desired_state = DesiredState::Canceled;
        order.waiting_amend = Some(request_id(2));
        order.waiting_cancel = Some(request_id(3));
        order.on_exchange_report(ExchangeReport::CancelRejected);
        assert_eq!(None, order.waiting_cancel);
        assert_eq!(Some(request_id(2)), order.waiting_amend);
        assert_eq!(OrderStatus::Live, order.status);
        assert_eq!(DesiredState::Canceled, order.desired_state);

        let mut order = filled_order();
        order.waiting_cancel = Some(request_id(4));
        order.on_exchange_report(ExchangeReport::CancelRejected);
        assert_eq!(OrderStatus::Filled, order.status);
        assert_eq!(None, order.waiting_cancel);
    }

    #[test]
    fn canceled_closes_open_orders_according_to_its_origin() {
        let mut order = new_order_with_sent_place();
        order.waiting_cancel = Some(request_id(2));
        order.on_exchange_report(ExchangeReport::Canceled {
            origin: CancelOrigin::Exchange,
        });
        assert_eq!(OrderStatus::Canceled, order.status);
        assert_eq!(None, order.waiting_place);
        assert_eq!(Some(request_id(2)), order.waiting_cancel);
        assert_eq!(DesiredState::Live, order.desired_state);

        let mut order = new_order_with_sent_place();
        order.waiting_cancel = Some(request_id(3));
        order.on_exchange_report(ExchangeReport::Canceled {
            origin: CancelOrigin::Request,
        });
        assert_eq!(OrderStatus::Canceled, order.status);
        assert_eq!(None, order.waiting_place);
        assert_eq!(None, order.waiting_cancel);

        let mut order = live_order();
        order.desired_state = DesiredState::Canceled;
        order.waiting_amend = Some(request_id(4));
        order.waiting_cancel = Some(request_id(5));
        order.on_exchange_report(ExchangeReport::Canceled {
            origin: CancelOrigin::Request,
        });
        assert_eq!(OrderStatus::Canceled, order.status);
        assert_eq!(None, order.waiting_cancel);
        assert_eq!(Some(request_id(4)), order.waiting_amend);
        assert_eq!(DesiredState::Canceled, order.desired_state);

        let mut order = live_order();
        order.waiting_cancel = Some(request_id(6));
        order.on_exchange_report(ExchangeReport::Canceled {
            origin: CancelOrigin::Exchange,
        });
        assert_eq!(OrderStatus::Canceled, order.status);
        assert_eq!(Some(request_id(6)), order.waiting_cancel);
        assert_eq!(DesiredState::Live, order.desired_state);
    }

    #[test]
    fn canceled_is_late_after_cancel_and_invalid_after_fill_or_reject() {
        let mut order = canceled_order();
        order.waiting_cancel = Some(request_id(2));
        let order_before = format!("{order:?}");
        order.on_exchange_report(ExchangeReport::Canceled {
            origin: CancelOrigin::Exchange,
        });
        assert_eq!(order_before, format!("{order:?}"));

        order.on_exchange_report(ExchangeReport::Canceled {
            origin: CancelOrigin::Request,
        });
        assert_eq!(OrderStatus::Canceled, order.status);
        assert_eq!(None, order.waiting_cancel);

        let mut order = filled_order();
        assert_order_panics_without_change(
            &mut order,
            "an order that was filled or rejected cannot be canceled",
            |order| {
                order.on_exchange_report(ExchangeReport::Canceled {
                    origin: CancelOrigin::Exchange,
                });
            },
        );

        let mut order = rejected_order();
        assert_order_panics_without_change(
            &mut order,
            "an order that was filled or rejected cannot be canceled",
            |order| {
                order.on_exchange_report(ExchangeReport::Canceled {
                    origin: CancelOrigin::Exchange,
                });
            },
        );
    }

    #[test]
    fn fills_advance_cumulative_quantity_to_filled() {
        let mut order = new_order_with_sent_place();
        order.waiting_amend = Some(request_id(2));
        order.waiting_cancel = Some(request_id(3));
        order.on_exchange_report(ExchangeReport::OrderNewFill {
            filled_size: dec!(4),
        });
        assert_eq!(OrderStatus::Live, order.status);
        assert_eq!(dec!(4), order.filled_size);
        assert_eq!(None, order.waiting_place);
        assert_eq!(Some(request_id(2)), order.waiting_amend);
        assert_eq!(Some(request_id(3)), order.waiting_cancel);
        assert_eq!(DesiredState::Live, order.desired_state);

        let order_before = format!("{order:?}");
        order.on_exchange_report(ExchangeReport::OrderNewFill {
            filled_size: dec!(4),
        });
        order.on_exchange_report(ExchangeReport::OrderNewFill {
            filled_size: dec!(3),
        });
        assert_eq!(order_before, format!("{order:?}"));

        order.on_exchange_report(ExchangeReport::OrderNewFill {
            filled_size: dec!(8),
        });
        assert_eq!(OrderStatus::Live, order.status);
        assert_eq!(dec!(8), order.filled_size);

        order.on_exchange_report(ExchangeReport::OrderNewFill {
            filled_size: dec!(10),
        });
        assert_eq!(OrderStatus::Filled, order.status);
        assert_eq!(dec!(10), order.filled_size);
        assert_eq!(Some(request_id(2)), order.waiting_amend);
        assert_eq!(Some(request_id(3)), order.waiting_cancel);
    }

    #[test]
    fn a_fill_can_complete_a_new_order_directly() {
        let mut order = new_order_with_sent_place();
        order.on_exchange_report(ExchangeReport::OrderNewFill {
            filled_size: dec!(10),
        });
        assert_eq!(OrderStatus::Filled, order.status);
        assert_eq!(dec!(10), order.filled_size);
        assert_eq!(None, order.waiting_place);
    }

    #[test]
    fn fill_reports_validate_quantity_and_do_not_revive_terminal_orders() {
        let mut order = live_order();
        for filled_size in [dec!(0), dec!(-1), dec!(11)] {
            assert_order_panics_without_change(
                &mut order,
                "a fill report must have a positive cumulative filled_size no greater than size",
                |order| {
                    order.on_exchange_report(ExchangeReport::OrderNewFill { filled_size });
                },
            );
        }

        let mut order = canceled_order();
        order.filled_size = dec!(4);
        assert_order_panics_without_change(
            &mut order,
            "a new fill arrived after the order reached a terminal state",
            |order| {
                order.on_exchange_report(ExchangeReport::OrderNewFill {
                    filled_size: dec!(5),
                });
            },
        );
        let order_before = format!("{order:?}");
        order.on_exchange_report(ExchangeReport::OrderNewFill {
            filled_size: dec!(4),
        });
        assert_eq!(order_before, format!("{order:?}"));

        let mut order = filled_order();
        let order_before = format!("{order:?}");
        order.on_exchange_report(ExchangeReport::OrderNewFill {
            filled_size: dec!(4),
        });
        assert_eq!(order_before, format!("{order:?}"));

        let mut order = rejected_order();
        assert_order_panics_without_change(
            &mut order,
            "a rejected order cannot have fills",
            |order| {
                order.on_exchange_report(ExchangeReport::OrderNewFill {
                    filled_size: dec!(4),
                });
            },
        );
    }

    #[test]
    fn order_filled_marks_open_orders_and_ignores_duplicates() {
        let mut order = new_order_with_sent_place();
        order.waiting_amend = Some(request_id(2));
        order.waiting_cancel = Some(request_id(3));
        order.on_exchange_report(ExchangeReport::OrderFilled);
        assert_eq!(OrderStatus::Filled, order.status);
        assert_eq!(order.size, order.filled_size);
        assert_eq!(None, order.waiting_place);
        assert_eq!(Some(request_id(2)), order.waiting_amend);
        assert_eq!(Some(request_id(3)), order.waiting_cancel);
        assert_eq!(DesiredState::Live, order.desired_state);

        let mut order = live_order();
        order.waiting_amend = Some(request_id(4));
        order.on_exchange_report(ExchangeReport::OrderFilled);
        assert_eq!(OrderStatus::Filled, order.status);
        assert_eq!(order.size, order.filled_size);
        assert_eq!(Some(request_id(4)), order.waiting_amend);

        let mut order = filled_order();
        let order_before = format!("{order:?}");
        order.on_exchange_report(ExchangeReport::OrderFilled);
        assert_eq!(order_before, format!("{order:?}"));

        for status in [OrderStatus::Canceled, OrderStatus::Rejected] {
            let mut order = live_order();
            order.status = status;
            assert_order_panics_without_change(
                &mut order,
                "a rejected or canceled order cannot be fully filled",
                |order| order.on_exchange_report(ExchangeReport::OrderFilled),
            );
        }
    }

    #[test]
    fn client_order_id_validates_and_formats_on_the_stack() {
        let timestamp = NonZeroU64::new(1_792_800_000_123_456_789).expect("nonzero");
        let numeric_id = ClientOrderId::from(timestamp);
        assert_eq!("1792800000123456789", numeric_id.as_str());
        assert_eq!("1792800000123456789", &*numeric_id);
        assert_eq!("1792800000123456789", numeric_id.to_string());
        assert_eq!("\"1792800000123456789\"", format!("{numeric_id:?}"));

        let custom_id: ClientOrderId = "strat_1-order_42".parse().expect("valid custom id");
        assert_eq!("strat_1-order_42", custom_id.as_str());

        assert_eq!(Err(ClientOrderIdError::Empty), ClientOrderId::new(""));
        assert!(matches!(
            ClientOrderId::new(&"x".repeat(MAX_CLIENT_ORDER_ID_LENGTH + 1)),
            Err(ClientOrderIdError::TooLong { .. })
        ));
        assert_eq!(
            Err(ClientOrderIdError::InvalidCharacter),
            ClientOrderId::new("bad/id")
        );
    }
}
