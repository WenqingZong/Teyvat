// AI TODO: okx应该有自己的一个目录, 而不是直接的okx.rs
use std::future::pending;

use tracing::info;

use layline::types::{ConnectedApi, UnderlyingType};

pub(super) const CONNECTED_APIS: &[ConnectedApi] = &[];

/// Placeholder for the OKX private WebSocket stream while OKX execution is unimplemented.
pub(crate) async fn run_dummy_stream(underlying_type: UnderlyingType, demo: bool) {
    info!(
        "OKX dummy execution stream started for {underlying_type:?} in demo={demo}; waiting for implementation"
    );
    pending::<()>().await;
}
