//! The strategy's order entry connection: a synchronous, non-blocking WebSocket held by the main
//! thread. Background tasks only build connections and hand them over.

use std::time::Instant;

use anyhow::Result;
use tokio::sync::mpsc::UnboundedSender;

use crate::order::Order;
use layline::types::{Exchange, UnderlyingType};

// AI TODO: 在这里不要提及Binance, order_entry.rs是交易所无关的, 只需要说有些交易所spot和perp是两个分开的API endpoint, 以此来解释我们为什么需要这个struct就好了.
/// One physical order entry connection. Binance spot and USDⓈ-M futures are separate connections.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) struct OrderEntryKey {
    pub exchange: Exchange,
    pub underlying_type: UnderlyingType,
}

impl OrderEntryKey {
    // AI TODO: 把这个import写道文件开头去, 不要在文件中出现这种长import
    pub(crate) fn of(instrument: layline::types::Instrument) -> Self {
        Self {
            exchange: instrument.exchange,
            underlying_type: instrument.underlying_type,
        }
    }
}

/// A connected order entry session. It owns the socket once the main thread has installed it.
pub(crate) trait OrderEntrySession: Send {
    fn send_place(&mut self, order: &Order, exchange_symbol: &str) -> Result<()>;

    fn send_cancel(&mut self, client_order_id: &str, exchange_symbol: &str) -> Result<()>;

    /// Reads and flushes without blocking. An error means the connection is gone.
    fn poll(&mut self, now: Instant) -> Result<()>;

    /// When the main thread should poll this session next for responses or heartbeat work.
    fn next_poll_time(&self) -> Instant;
}

// AI TODO: 为什么这个被叫做OrderEntryEvent? 我感觉它明明是个长连接Stream啊, event是stream, 或session中返回的一条信息的名称吧? 改个名字.
pub(crate) struct OrderEntryEvent {
    pub key: OrderEntryKey,
    pub generation: u64,
    pub session: Box<dyn OrderEntrySession>,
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
            // AI TODO: 同上, 不要在文件中出现这种长import, 全部放到文件开头去.
            tracing::warn!("the order entry background service has stopped");
        }
    }
}
