use serde::{Deserialize, Serialize};
use strum::{Display, EnumCount, EnumString, FromRepr};

#[derive(
    Clone,
    Copy,
    Debug,
    Deserialize,
    Display,
    EnumCount,
    EnumString,
    Eq,
    FromRepr,
    Hash,
    PartialEq,
    Serialize,
)]
#[repr(u8)]
pub enum UnderlyingType {
    #[serde(rename = "SPOT")]
    #[strum(to_string = "SPOT")]
    Spot = 0,
    /// Straight (linear) perpetual only; inverse perpetuals are not supported yet.
    #[serde(rename = "PERP")]
    #[strum(to_string = "PERP")]
    Perpetual = 1,
}
