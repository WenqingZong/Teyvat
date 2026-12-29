use serde::{Deserialize, Serialize};
use strum::{Display, EnumCount, EnumIter, FromRepr};

/// Serde spelling matches `Display`, so JSON keys read like ring paths.
#[derive(
    Clone,
    Copy,
    Debug,
    Deserialize,
    Display,
    EnumCount,
    EnumIter,
    Eq,
    FromRepr,
    Hash,
    Ord,
    PartialEq,
    PartialOrd,
    Serialize,
)]
#[repr(u8)]
pub enum Exchange {
    Binance = 0,
    #[serde(rename = "OKX")]
    #[strum(to_string = "OKX")]
    Okx = 1,
}
