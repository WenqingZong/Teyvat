//! The in-flight exchange requests one strategy has outstanding.
//!
//! A request leaves this map as soon as its final result arrives; completed-request history belongs
//! to the OrderManager.

use std::collections::HashMap;
use std::collections::hash_map::Entry;

use crate::order::{ClientOrderId, RequestId};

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
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct InflightRequestManager(HashMap<RequestId, RequestRecord>);

impl InflightRequestManager {
    /// Starts a request in `PendingSent`.
    pub fn start(
        &mut self,
        request_id: RequestId,
        client_order_id: ClientOrderId,
        kind: RequestKind,
    ) {
        match self.0.entry(request_id) {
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

    /// The status of an in-flight request. Missing and finished requests both have no status.
    pub fn status(&self, request_id: RequestId) -> Option<RequestStatus> {
        self.0.get(&request_id).map(|request| request.status)
    }

    /// Returns the in-flight request record if `request_id` is still active.
    pub fn get(&self, request_id: RequestId) -> Option<&RequestRecord> {
        self.0.get(&request_id)
    }

    /// Marks a request as handed to the transport.
    pub fn mark_sent(&mut self, request_id: RequestId) {
        let Some(request) = self.0.get_mut(&request_id) else {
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
    pub fn acknowledge(&mut self, request_id: RequestId) {
        let Some(request) = self.0.get_mut(&request_id) else {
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
    pub fn complete(&mut self, request_id: RequestId) {
        let _removed_request = self.0.remove(&request_id).unwrap_or_else(|| {
            panic!(
                "unexpected request state: request_id={request_id} cannot be completed because it is not in flight"
            )
        });
    }

    /// Removes a request that will never be sent. It is the same storage operation as `complete`;
    /// the distinct name records that the request did not finish at the exchange.
    pub fn abort(&mut self, request_id: RequestId) {
        self.complete(request_id);
    }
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

    fn client_id(text: &str) -> ClientOrderId {
        ClientOrderId::new(text).expect("test client order id is valid")
    }

    #[test]
    fn start_tracks_the_request_by_client_order_id() {
        let mut request_manager = InflightRequestManager::default();
        let first_request_id = request_id(1);
        request_manager.start(first_request_id, client_id("client-1"), RequestKind::Amend);
        let request = request_manager
            .get(first_request_id)
            .expect("the started request is in flight");
        assert_eq!("client-1", request.client_order_id.as_str());
        assert_eq!(RequestKind::Amend, request.kind);
        assert_eq!(RequestStatus::PendingSent, request.status);
        assert_eq!(
            Some(RequestStatus::PendingSent),
            request_manager.status(first_request_id)
        );
    }

    #[test]
    fn start_refuses_to_replace_an_in_flight_request() {
        let mut request_manager = InflightRequestManager::default();
        let first_request_id = request_id(1);
        request_manager.start(first_request_id, client_id("client-1"), RequestKind::Place);
        assert_request_manager_panics_without_change(
            &mut request_manager,
            "is already in flight for client_order_id=client-2",
            |request_manager| {
                request_manager.start(first_request_id, client_id("client-2"), RequestKind::Amend);
            },
        );
    }

    #[test]
    fn status_is_none_for_a_missing_or_finished_request() {
        let mut request_manager = InflightRequestManager::default();
        let finished_request_id = request_id(1);
        assert_eq!(None, request_manager.status(finished_request_id));
        request_manager.start(
            finished_request_id,
            client_id("client-1"),
            RequestKind::Place,
        );
        request_manager.complete(finished_request_id);
        assert_eq!(None, request_manager.status(finished_request_id));
    }

    #[test]
    fn mark_sent_requires_a_pending_sent_request() {
        let mut request_manager = InflightRequestManager::default();
        let first_request_id = request_id(1);
        request_manager.start(first_request_id, client_id("client-1"), RequestKind::Place);
        request_manager.mark_sent(first_request_id);
        assert_eq!(
            Some(RequestStatus::PendingAck),
            request_manager.status(first_request_id)
        );

        assert_request_manager_panics_without_change(
            &mut request_manager,
            "can only be marked as sent while PendingSent",
            |request_manager| request_manager.mark_sent(first_request_id),
        );
        let missing_request_id = request_id(2);
        assert_request_manager_panics_without_change(
            &mut request_manager,
            "cannot be marked as sent because it is not in flight",
            |request_manager| request_manager.mark_sent(missing_request_id),
        );
    }

    #[test]
    fn acknowledge_requires_a_pending_ack_request() {
        let mut request_manager = InflightRequestManager::default();
        let first_request_id = request_id(1);
        request_manager.start(first_request_id, client_id("client-1"), RequestKind::Amend);
        assert_request_manager_panics_without_change(
            &mut request_manager,
            "can receive an ack only while PendingAck",
            |request_manager| request_manager.acknowledge(first_request_id),
        );
        request_manager.mark_sent(first_request_id);
        request_manager.acknowledge(first_request_id);
        assert_eq!(
            Some(RequestStatus::AckReceived),
            request_manager.status(first_request_id)
        );
        assert_request_manager_panics_without_change(
            &mut request_manager,
            "can receive an ack only while PendingAck",
            |request_manager| request_manager.acknowledge(first_request_id),
        );
        let missing_request_id = request_id(2);
        assert_request_manager_panics_without_change(
            &mut request_manager,
            "cannot be acknowledged because it is not in flight",
            |request_manager| request_manager.acknowledge(missing_request_id),
        );
    }

    #[test]
    fn complete_and_abort_remove_the_request() {
        let mut request_manager = InflightRequestManager::default();
        let completed_request_id = request_id(1);
        let aborted_request_id = request_id(2);
        request_manager.start(
            completed_request_id,
            client_id("client-1"),
            RequestKind::Place,
        );
        request_manager.start(
            aborted_request_id,
            client_id("client-2"),
            RequestKind::Cancel,
        );
        request_manager.complete(completed_request_id);
        request_manager.abort(aborted_request_id);
        assert_eq!(None, request_manager.status(completed_request_id));
        assert_eq!(None, request_manager.status(aborted_request_id));
        assert_request_manager_panics_without_change(
            &mut request_manager,
            "cannot be completed because it is not in flight",
            |request_manager| request_manager.complete(completed_request_id),
        );
        assert_request_manager_panics_without_change(
            &mut request_manager,
            "cannot be completed because it is not in flight",
            |request_manager| request_manager.abort(aborted_request_id),
        );
    }
}
