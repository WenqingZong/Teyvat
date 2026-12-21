//! The in-flight exchange requests one strategy has outstanding.
//!
//! A request leaves this map as soon as its final result arrives; completed-request history belongs
//! to the OrderManager.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::num::NonZeroU64;

// AI TODO: 定义放在这里不太好, ClientOrderId, 和OrderId, 逻辑上是同一类的东西, 放到order.rs里面统一定义把.
/// Identifies an order in our system. It exists before the exchange assigns an exchange order id.
pub type ClientOrderId = String;

/// Identifies one request from this strategy. The OrderManager assigns the non-zero id.
pub type RequestId = NonZeroU64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestStatus {
    PendingSent,
    PendingAck,
    /// Common internal model for every exchange; an exchange does not have to send an ack.
    AckReceived,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestKind {
    Place,
    Amend,
    Cancel,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestRecord {
    pub client_order_id: ClientOrderId,
    pub kind: RequestKind,
    pub status: RequestStatus,
}

/// Requests that are still in flight. Finished requests are removed.
pub type InflightRequestManager = HashMap<RequestId, RequestRecord>;

/// Starts a request in `PendingSent`.
pub fn start(
    request_manager: &mut InflightRequestManager,
    request_id: RequestId,
    client_order_id: ClientOrderId,
    kind: RequestKind,
) {
    match request_manager.entry(request_id) {
        Entry::Vacant(entry) => {
            entry.insert(RequestRecord {
                client_order_id,
                kind,
                status: RequestStatus::PendingSent,
            });
        }
        Entry::Occupied(entry) => {
            let request = entry.get();
            panic!(
                "unexpected request state: request_id={request_id} is already in flight for client_order_id={client_order_id}; request={request:?}"
            );
        }
    }
}

// AI TODO: 抱歉, InflightRequestManager的类型应该定义为HashMap的Newtype的, 那样就可以用impl InflightRequestManager这样的写法, 为它添加方法了, 而不是现在
// 这种, 类似于c的写法, 明明就是基于InflightRequestManager实例的方法, 却只能写的像函数一样.
/// The status of an in-flight request. Missing and finished requests both have no status.
pub fn status(
    request_manager: &InflightRequestManager,
    request_id: RequestId,
) -> Option<RequestStatus> {
    request_manager
        .get(&request_id)
        .map(|request| request.status)
}

/// Marks a request as handed to the transport.
pub fn mark_sent(request_manager: &mut InflightRequestManager, request_id: RequestId) {
    let Some(request) = request_manager.get_mut(&request_id) else {
        panic!(
            "unexpected request state: request_id={request_id} cannot be marked as sent because it is not in flight"
        );
    };
    if request.status != RequestStatus::PendingSent {
        panic!(
            "unexpected request state: request_id={request_id} can only be marked as sent while PendingSent; request={request:?}"
        );
    }
    request.status = RequestStatus::PendingAck;
}

/// Records an exchange acknowledgement.
pub fn acknowledge(request_manager: &mut InflightRequestManager, request_id: RequestId) {
    let Some(request) = request_manager.get_mut(&request_id) else {
        panic!(
            "unexpected request state: request_id={request_id} cannot be acknowledged because it is not in flight"
        );
    };
    if request.status != RequestStatus::PendingAck {
        panic!(
            "unexpected request state: request_id={request_id} can receive an ack only while PendingAck; request={request:?}"
        );
    }
    request.status = RequestStatus::AckReceived;
}

/// Removes a request after its final result.
pub fn complete(request_manager: &mut InflightRequestManager, request_id: RequestId) {
    let _removed_request = request_manager
        .remove(&request_id)
        .unwrap_or_else(|| {
            panic!(
                "unexpected request state: request_id={request_id} cannot be completed because it is not in flight"
            )
        });
}

/// Removes a request that will never be sent. It is the same storage operation as `complete`;
/// the distinct name records that the request did not finish at the exchange.
pub fn abort(request_manager: &mut InflightRequestManager, request_id: RequestId) {
    complete(request_manager, request_id);
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::num::NonZeroU64;
    use std::panic::{AssertUnwindSafe, catch_unwind};

    use super::*;

    // Deferred to OrderManager tests: late acks after a final result and attribution to a
    // completed request attempt need a completed-request history that this in-flight map does
    // not keep.

    fn request_id(value: u64) -> RequestId {
        NonZeroU64::new(value).expect("test request ids are nonzero")
    }

    fn start_request(
        request_manager: &mut InflightRequestManager,
        request_id: RequestId,
        client_order_id: &str,
        kind: RequestKind,
    ) {
        start(
            request_manager,
            request_id,
            client_order_id.to_owned(),
            kind,
        );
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

    fn assert_request_manager_panics_without_change(
        request_manager: &mut InflightRequestManager,
        expected_reason: &str,
        action: impl FnOnce(&mut InflightRequestManager),
    ) {
        let request_manager_before = format!("{request_manager:?}");
        let panic_result = catch_unwind(AssertUnwindSafe(|| action(request_manager)));
        let payload = panic_result.expect_err("the action is expected to panic");
        let message = panic_message(payload);
        assert!(
            message.contains("unexpected request state:"),
            "the panic must explain the unexpected request state, got {message:?}"
        );
        assert!(
            message.contains("request_id="),
            "the panic must include the request id, got {message:?}"
        );
        assert!(
            message.contains(expected_reason),
            "the panic must contain {expected_reason:?}, got {message:?}"
        );
        assert_eq!(request_manager_before, format!("{request_manager:?}"));
    }

    #[test]
    fn start_tracks_the_request_by_client_order_id() {
        let mut request_manager = InflightRequestManager::default();
        let first_request_id = request_id(1);
        start(
            &mut request_manager,
            first_request_id,
            "client-1".to_owned(),
            RequestKind::Amend,
        );
        let request = request_manager
            .get(&first_request_id)
            .expect("the started request is in flight");
        assert_eq!("client-1", request.client_order_id);
        assert_eq!(RequestKind::Amend, request.kind);
        assert_eq!(RequestStatus::PendingSent, request.status);
        assert_eq!(
            Some(RequestStatus::PendingSent),
            status(&request_manager, first_request_id)
        );
    }

    #[test]
    fn start_refuses_to_replace_an_in_flight_request() {
        let mut request_manager = InflightRequestManager::default();
        let first_request_id = request_id(1);
        start_request(
            &mut request_manager,
            first_request_id,
            "client-1",
            RequestKind::Place,
        );
        assert_request_manager_panics_without_change(
            &mut request_manager,
            "is already in flight for client_order_id=client-2",
            |request_manager| {
                start_request(
                    request_manager,
                    first_request_id,
                    "client-2",
                    RequestKind::Amend,
                );
            },
        );
    }

    #[test]
    fn status_is_none_for_a_missing_or_finished_request() {
        let mut request_manager = InflightRequestManager::default();
        let finished_request_id = request_id(1);
        assert_eq!(None, status(&request_manager, finished_request_id));
        start_request(
            &mut request_manager,
            finished_request_id,
            "client-1",
            RequestKind::Place,
        );
        complete(&mut request_manager, finished_request_id);
        assert_eq!(None, status(&request_manager, finished_request_id));
    }

    #[test]
    fn mark_sent_requires_a_pending_sent_request() {
        let mut request_manager = InflightRequestManager::default();
        let first_request_id = request_id(1);
        start_request(
            &mut request_manager,
            first_request_id,
            "client-1",
            RequestKind::Place,
        );
        mark_sent(&mut request_manager, first_request_id);
        assert_eq!(
            Some(RequestStatus::PendingAck),
            status(&request_manager, first_request_id)
        );

        assert_request_manager_panics_without_change(
            &mut request_manager,
            "can only be marked as sent while PendingSent",
            |request_manager| mark_sent(request_manager, first_request_id),
        );
        let missing_request_id = request_id(2);
        assert_request_manager_panics_without_change(
            &mut request_manager,
            "cannot be marked as sent because it is not in flight",
            |request_manager| mark_sent(request_manager, missing_request_id),
        );
    }

    #[test]
    fn acknowledge_requires_a_pending_ack_request() {
        let mut request_manager = InflightRequestManager::default();
        let first_request_id = request_id(1);
        start_request(
            &mut request_manager,
            first_request_id,
            "client-1",
            RequestKind::Amend,
        );
        assert_request_manager_panics_without_change(
            &mut request_manager,
            "can receive an ack only while PendingAck",
            |request_manager| acknowledge(request_manager, first_request_id),
        );
        mark_sent(&mut request_manager, first_request_id);
        acknowledge(&mut request_manager, first_request_id);
        assert_eq!(
            Some(RequestStatus::AckReceived),
            status(&request_manager, first_request_id)
        );
        assert_request_manager_panics_without_change(
            &mut request_manager,
            "can receive an ack only while PendingAck",
            |request_manager| acknowledge(request_manager, first_request_id),
        );
        let missing_request_id = request_id(2);
        assert_request_manager_panics_without_change(
            &mut request_manager,
            "cannot be acknowledged because it is not in flight",
            |request_manager| acknowledge(request_manager, missing_request_id),
        );
    }

    #[test]
    fn complete_and_abort_remove_the_request() {
        let mut request_manager = InflightRequestManager::default();
        let completed_request_id = request_id(1);
        let aborted_request_id = request_id(2);
        start_request(
            &mut request_manager,
            completed_request_id,
            "client-1",
            RequestKind::Place,
        );
        start_request(
            &mut request_manager,
            aborted_request_id,
            "client-2",
            RequestKind::Cancel,
        );
        complete(&mut request_manager, completed_request_id);
        abort(&mut request_manager, aborted_request_id);
        assert_eq!(None, status(&request_manager, completed_request_id));
        assert_eq!(None, status(&request_manager, aborted_request_id));
        assert_request_manager_panics_without_change(
            &mut request_manager,
            "cannot be completed because it is not in flight",
            |request_manager| complete(request_manager, completed_request_id),
        );
        assert_request_manager_panics_without_change(
            &mut request_manager,
            "cannot be completed because it is not in flight",
            |request_manager| abort(request_manager, aborted_request_id),
        );
    }
}
