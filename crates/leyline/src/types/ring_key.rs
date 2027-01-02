use std::fmt::{Display, Formatter, Result as FormatResult};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::types::{Exchange, MarketDataType, UnderlyingType};

/// Identifies one global SPMC shared-memory ring: every instrument of the same exchange,
/// underlying type and market data type shares it, so the provider writes each message once and
/// every strategy maps the same ring read-only and filters locally.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub struct RingKey {
    pub exchange: Exchange,
    pub underlying_type: UnderlyingType,
    pub market_data_type: MarketDataType,
}

impl RingKey {
    /// Global ring path shared by every strategy reading this `(exchange, underlying_type,
    /// market_data_type)`.
    pub fn file_path(&self, root_directory: &Path) -> PathBuf {
        root_directory.join(format!("{self}.dat"))
    }
}

impl Display for RingKey {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FormatResult {
        write!(
            formatter,
            "{}/{}/{}",
            self.exchange, self.underlying_type, self.market_data_type
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_path_nests_exchange_underlying_type_and_market_data_type() {
        let ring_key = RingKey {
            exchange: Exchange::Okx,
            underlying_type: UnderlyingType::Perpetual,
            market_data_type: MarketDataType::Trade,
        };
        assert_eq!(
            PathBuf::from("/dev/shm/OKX/PERP/TRADE.dat"),
            ring_key.file_path(Path::new("/dev/shm"))
        );
    }
}
