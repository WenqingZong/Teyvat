//! The provider's endpoint set, on top of the shared WebSocket layer in [`layline::websocket`].

mod endpoint_set;

pub(super) use endpoint_set::{EndpointId, EndpointSet, EndpointState, TopicsByKey};
