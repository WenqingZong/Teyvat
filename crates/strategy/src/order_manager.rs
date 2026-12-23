use tracing::info;

use crate::order::{ClientOrderId, ExchangeReport, OrderId};
use layline::types::Instrument;

/// One normalized order fact from an exchange.
#[derive(Debug)]
pub struct OrderUpdate {
    pub instrument: Instrument,
    pub client_order_id: ClientOrderId,
    pub order_id_option: Option<OrderId>,
    pub report: ExchangeReport,
}

/// Owns one strategy's orders and in-flight requests.
///
/// The state machine is not implemented in this scaffold; this placeholder only logs updates.
pub struct OrderManager;

impl Default for OrderManager {
    fn default() -> Self {
        Self::new()
    }
}

impl OrderManager {
    pub fn new() -> Self {
        info!("OrderManager initialized");
        Self
    }

    pub fn on_order_update(&mut self, update: OrderUpdate) {
        info!("OrderManager received order update: {update:?}");
    }
}
