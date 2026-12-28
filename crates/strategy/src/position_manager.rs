use std::collections::HashMap;

use rust_decimal::Decimal;
use tracing::info;

use layline::types::{Currency, Exchange, Instrument};

/// A spot currency balance with free and locked quantities.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpotBalance {
    pub available: Decimal,
    pub locked: Decimal,
}

/// One normalized position or balance update from an exchange.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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

/// Owns the latest positions and balances of one strategy on Hot Core 1.
#[derive(Debug, Default)]
pub struct PositionManager {
    perpetual_positions: HashMap<Instrument, Decimal>,
    spot_balances: HashMap<(Exchange, Currency), SpotBalance>,
}

impl PositionManager {
    pub fn new() -> Self {
        info!("PositionManager initialized");
        Self::default()
    }

    /// The signed perpetual position for `instrument`, or zero when flat / not yet reported.
    pub fn perpetual_position(&self, instrument: Instrument) -> Decimal {
        self.perpetual_positions
            .get(&instrument)
            .copied()
            .unwrap_or(Decimal::ZERO)
    }

    /// The latest spot balance reported for `(exchange, currency)`.
    pub fn spot_balance(&self, exchange: Exchange, currency: Currency) -> Option<SpotBalance> {
        self.spot_balances.get(&(exchange, currency)).copied()
    }

    pub fn on_position_update(&mut self, update: PositionUpdate) {
        match update {
            PositionUpdate::Perpetual { instrument, size } => {
                self.perpetual_positions.insert(instrument, size);
            }
            PositionUpdate::Balance {
                exchange,
                currency,
                available,
                locked,
            } => {
                self.spot_balances
                    .insert((exchange, currency), SpotBalance { available, locked });
            }
        }
        info!("PositionManager applied position update: {update:?}");
    }
}

#[cfg(test)]
mod tests {
    use rust_decimal::dec;

    use super::*;
    use layline::testing::test_instrument;
    use layline::types::UnderlyingType;

    #[test]
    fn updates_perpetual_positions_and_spot_balances() {
        let instrument = test_instrument(
            Exchange::Binance,
            Currency::Btc,
            Currency::Usdt,
            UnderlyingType::Perpetual,
        );
        let mut manager = PositionManager::new();
        assert_eq!(Decimal::ZERO, manager.perpetual_position(instrument));
        assert_eq!(
            None,
            manager.spot_balance(Exchange::Binance, Currency::Usdt)
        );

        manager.on_position_update(PositionUpdate::Perpetual {
            instrument,
            size: dec!(-0.25),
        });
        manager.on_position_update(PositionUpdate::Balance {
            exchange: Exchange::Binance,
            currency: Currency::Usdt,
            available: dec!(1000.5),
            locked: dec!(25),
        });

        assert_eq!(dec!(-0.25), manager.perpetual_position(instrument));
        assert_eq!(
            Some(SpotBalance {
                available: dec!(1000.5),
                locked: dec!(25),
            }),
            manager.spot_balance(Exchange::Binance, Currency::Usdt)
        );
    }
}
