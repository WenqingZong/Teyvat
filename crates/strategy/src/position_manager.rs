use rust_decimal::Decimal;
use tracing::info;

use layline::types::{Currency, Exchange, Instrument};

/// One normalized position or balance update from an exchange.
#[derive(Debug)]
pub enum PositionUpdate {
    /// A perpetual or futures position; short positions have a negative size.
    Perpetual {
        instrument: Instrument,
        size: Decimal,
    },
    /// A spot balance; spot has no per-instrument position.
    Balance {
        exchange: Exchange,
        currency: Currency,
        available: Decimal,
        locked: Decimal,
    },
}

/// Owns the latest positions and balances of one strategy.
///
/// The state machine is not implemented in this scaffold; this placeholder only logs updates.
pub struct PositionManager;

impl Default for PositionManager {
    fn default() -> Self {
        Self::new()
    }
}

impl PositionManager {
    pub fn new() -> Self {
        info!("PositionManager initialized");
        Self
    }

    pub fn on_position_update(&mut self, update: PositionUpdate) {
        info!("PositionManager received position update: {update:?}");
    }
}
