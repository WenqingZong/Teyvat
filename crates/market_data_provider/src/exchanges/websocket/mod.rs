//! The provider's endpoint set, on top of the shared WebSocket layer in [`layline::websocket`].

mod endpoint_set;

#[cfg(test)]
pub(super) use endpoint_set::EndpointState;
pub(super) use endpoint_set::{EndpointId, EndpointSet, TopicsByKey};
