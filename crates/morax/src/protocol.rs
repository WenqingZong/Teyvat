//! Venue-agnostic cross-core protocol between Hot Core 1 (`OrderManager` / `PositionManager`) and
//! Hot Core 2 (`ExecutionWorker`).
//!
//! Outbound `OrderCommand` values are fixed-size and `Copy` so Hot Core 1 never performs heap
//! allocations or hands heap pointers across threads when placing or canceling orders.

use std::fmt::{Debug, Display, Formatter, Result as FormatResult};
use std::ops::Deref;
use std::str::from_utf8;

use rust_decimal::Decimal;

use crate::order::{ClientOrderId, ExchangeReport, OrderId, OrderType, RequestId};
use layline::types::{Currency, Exchange, Instrument, Side, UnderlyingType};

/// Maximum length of a venue-native instrument symbol (for example `ZHONGJIUSDT` or
/// `BTC-USDT-SWAP`).
pub const MAX_EXCHANGE_SYMBOL_LENGTH: usize = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ExchangeSymbolError {
    #[error("exchange symbol must not be empty")]
    Empty,
    #[error("exchange symbol length {length} exceeds {MAX_EXCHANGE_SYMBOL_LENGTH}")]
    TooLong { length: usize },
    #[error("exchange symbol must contain only printable ASCII characters")]
    NonAscii,
}

/// Fixed-capacity stack-allocated venue symbol (`Copy`, zero heap allocation).
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct ExchangeSymbol {
    bytes: [u8; MAX_EXCHANGE_SYMBOL_LENGTH],
    length: u8,
}

impl ExchangeSymbol {
    pub fn new(text: &str) -> Result<Self, ExchangeSymbolError> {
        let raw = text.as_bytes();
        if raw.is_empty() {
            return Err(ExchangeSymbolError::Empty);
        }
        if raw.len() > MAX_EXCHANGE_SYMBOL_LENGTH {
            return Err(ExchangeSymbolError::TooLong { length: raw.len() });
        }
        if !raw.iter().all(u8::is_ascii_graphic) {
            return Err(ExchangeSymbolError::NonAscii);
        }
        let mut bytes = [0u8; MAX_EXCHANGE_SYMBOL_LENGTH];
        bytes[..raw.len()].copy_from_slice(raw);
        Ok(Self {
            bytes,
            length: raw.len() as u8,
        })
    }

    pub fn as_str(&self) -> &str {
        from_utf8(&self.bytes[..usize::from(self.length)])
            .expect("ExchangeSymbol validates ASCII bytes on construction")
    }
}

impl Deref for ExchangeSymbol {
    type Target = str;

    fn deref(&self) -> &str {
        self.as_str()
    }
}

impl Display for ExchangeSymbol {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FormatResult {
        formatter.write_str(self.as_str())
    }
}

impl Debug for ExchangeSymbol {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FormatResult {
        Debug::fmt(self.as_str(), formatter)
    }
}

/// Identifies one venue market slice (`Exchange` + `UnderlyingType`), selecting one order-entry
/// session and one private user-data stream on venues that separate spot and perpetual APIs.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct VenueMarketKey {
    pub exchange: Exchange,
    pub underlying_type: UnderlyingType,
}

impl VenueMarketKey {
    pub fn of(instrument: Instrument) -> Self {
        Self {
            exchange: instrument.exchange,
            underlying_type: instrument.underlying_type,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PlaceOrderCommand {
    pub request_id: RequestId,
    pub client_order_id: ClientOrderId,
    pub venue_market_key: VenueMarketKey,
    pub exchange_symbol: ExchangeSymbol,
    pub side: Side,
    pub order_type: OrderType,
    pub price: Decimal,
    pub size: Decimal,
    pub post_only: bool,
    pub reduce_only: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CancelOrderCommand {
    pub request_id: RequestId,
    pub client_order_id: ClientOrderId,
    pub venue_market_key: VenueMarketKey,
    pub exchange_symbol: ExchangeSymbol,
}

/// Outbound command sent from Hot Core 1 (`OrderManager`) to Hot Core 2 (`ExecutionWorker`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OrderCommand {
    Place(PlaceOrderCommand),
    Cancel(CancelOrderCommand),
}

impl OrderCommand {
    pub fn request_id(&self) -> RequestId {
        match self {
            Self::Place(command) => command.request_id,
            Self::Cancel(command) => command.request_id,
        }
    }

    pub fn venue_market_key(&self) -> VenueMarketKey {
        match self {
            Self::Place(command) => command.venue_market_key,
            Self::Cancel(command) => command.venue_market_key,
        }
    }
}

/// One normalized order fact from an exchange.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderUpdate {
    pub instrument: Instrument,
    pub client_order_id: ClientOrderId,
    pub order_id_option: Option<OrderId>,
    pub request_id_option: Option<RequestId>,
    pub exchange_report: ExchangeReport,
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

/// Inbound event sent from Hot Core 2 (`ExecutionWorker`) back to Hot Core 1 (`TradingCore`).
///
/// Using a single SPSC event ring preserves strict FIFO causal ordering across connection status
/// transitions, command outcomes, order updates and position updates.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecutionEvent {
    /// Whether the order-entry session for `market` is currently connected and ready.
    OrderEntryStatusChanged {
        market: VenueMarketKey,
        ready: bool,
    },
    /// Core 2 wrote and flushed `request_id` onto the wire (`PendingSent -> PendingAck`).
    CommandSent {
        request_id: RequestId,
    },
    /// Core 2 popped `request_id` while the socket was already down; zero bytes reached the wire,
    /// so Core 1 can safely roll back local waiting state.
    CommandNotSent {
        request_id: RequestId,
    },
    Order(OrderUpdate),
    Position(PositionUpdate),
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use rust_decimal::dec;

    use super::*;
    use crate::order::OrderType;
    use layline::testing::test_instrument;
    use layline::types::Currency;

    #[test]
    fn exchange_symbol_validates_bounds_and_ascii() {
        let symbol = ExchangeSymbol::new("BTCUSDT").expect("valid symbol");
        assert_eq!("BTCUSDT", symbol.as_str());
        assert_eq!("BTCUSDT", &*symbol);
        assert_eq!("BTCUSDT", symbol.to_string());
        assert_eq!("\"BTCUSDT\"", format!("{symbol:?}"));

        assert_eq!(Err(ExchangeSymbolError::Empty), ExchangeSymbol::new(""));
        assert!(matches!(
            ExchangeSymbol::new(&"A".repeat(MAX_EXCHANGE_SYMBOL_LENGTH + 1)),
            Err(ExchangeSymbolError::TooLong { .. })
        ));
        assert_eq!(
            Err(ExchangeSymbolError::NonAscii),
            ExchangeSymbol::new("BTC USDT")
        );
    }

    #[test]
    fn order_command_accessors_return_request_id_and_market() {
        let instrument = test_instrument(
            Exchange::Binance,
            Currency::Btc,
            Currency::Usdt,
            UnderlyingType::Perpetual,
        );
        let market = VenueMarketKey::of(instrument);
        let request_id = NonZeroU64::new(42).expect("nonzero");
        let client_order_id = ClientOrderId::from_nanoseconds(request_id);
        let exchange_symbol = ExchangeSymbol::new("BTCUSDT").expect("valid symbol");

        let place = OrderCommand::Place(PlaceOrderCommand {
            request_id,
            client_order_id,
            venue_market_key: market,
            exchange_symbol,
            side: Side::Buy,
            order_type: OrderType::Limit,
            price: dec!(100),
            size: dec!(1),
            post_only: true,
            reduce_only: false,
        });
        assert_eq!(request_id, place.request_id());
        assert_eq!(market, place.venue_market_key());

        let cancel = OrderCommand::Cancel(CancelOrderCommand {
            request_id,
            client_order_id,
            venue_market_key: market,
            exchange_symbol,
        });
        assert_eq!(request_id, cancel.request_id());
        assert_eq!(market, cancel.venue_market_key());
    }
}
