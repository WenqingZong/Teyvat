//! The strategy's order entry connection: a synchronous, non-blocking WebSocket held by the main
//! thread. Background tasks only build connections and hand them over.

use std::time::Instant;

use anyhow::Result;
use tokio::sync::mpsc::UnboundedSender;
use tracing::warn;

use crate::order::{ClientOrderId, Order, RequestId};
use layline::types::{Exchange, Instrument, UnderlyingType};

/// One physical order entry connection. Some exchanges use separate APIs for spot and perps.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) struct OrderEntryKey {
    pub exchange: Exchange,
    pub underlying_type: UnderlyingType,
}

impl OrderEntryKey {
    pub(crate) fn of(instrument: Instrument) -> Self {
        Self {
            exchange: instrument.exchange,
            underlying_type: instrument.underlying_type,
        }
    }
}

/// A connected order entry connection. It owns the socket once the main thread has installed it.
///
/// The connection is built on the background runtime and sent through the session channel to the
/// strategy main thread, so it must be `Send`. After the handoff only the main thread owns it.
pub(crate) trait OrderEntryConnection: Send {
    fn send_place(
        &mut self,
        order: &Order,
        exchange_symbol: &str,
        request_id: RequestId,
    ) -> Result<()>;

    fn send_cancel(
        &mut self,
        client_order_id: &ClientOrderId,
        exchange_symbol: &str,
        request_id: RequestId,
    ) -> Result<()>;

    /// Reads and flushes without blocking. An error means the connection is gone.
    fn poll(&mut self, now: Instant) -> Result<()>;

    /// When the main thread should poll this session next for responses or heartbeat work.
    fn next_poll_time(&self) -> Instant;
}

/// A completed order entry session handed from the background service to the main thread.
pub(crate) struct OrderEntrySession {
    pub key: OrderEntryKey,
    pub generation: u64,
    pub connection: Box<dyn OrderEntryConnection>,
}

pub(crate) struct OrderEntryConnectRequest {
    pub key: OrderEntryKey,
    pub generation: u64,
}

/// Sends connect requests to the background service; it never touches an installed session.
pub(crate) struct OrderEntryBackgroundHandle {
    request_sender: UnboundedSender<OrderEntryConnectRequest>,
}

impl OrderEntryBackgroundHandle {
    pub(crate) fn new(request_sender: UnboundedSender<OrderEntryConnectRequest>) -> Self {
        Self { request_sender }
    }

    pub(crate) fn connect(&self, key: OrderEntryKey, generation: u64) {
        if self
            .request_sender
            .send(OrderEntryConnectRequest { key, generation })
            .is_err()
        {
            warn!("the order entry background service has stopped");
        }
    }
}
