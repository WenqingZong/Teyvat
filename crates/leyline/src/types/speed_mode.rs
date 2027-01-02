use serde::{Deserialize, Serialize};
use strum::{Display, FromRepr};

/// Operating mode shared by the market data provider and every strategy on the same host.
///
/// Configuring `[affinity]` selects [`SpeedMode::HighSpeed`] (dedicated pinned cores and 100%
/// busy polling); omitting `[affinity]` selects [`SpeedMode::LowSpeed`] (event-driven I/O and
/// sleeping poll loops). The provider and every strategy connected to it must run in the same
/// mode.
#[derive(Clone, Copy, Debug, Deserialize, Display, Eq, FromRepr, Hash, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
#[repr(u8)]
pub enum SpeedMode {
    LowSpeed,
    HighSpeed,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn speed_mode_displays_and_serializes_in_snake_case() {
        assert_eq!("low_speed", SpeedMode::LowSpeed.to_string());
        assert_eq!("high_speed", SpeedMode::HighSpeed.to_string());
        assert_eq!(
            SpeedMode::LowSpeed,
            serde_json::from_str::<SpeedMode>("\"low_speed\"")
                .expect("low_speed is expected to deserialize")
        );
        assert_eq!(
            SpeedMode::HighSpeed,
            serde_json::from_str::<SpeedMode>("\"high_speed\"")
                .expect("high_speed is expected to deserialize")
        );
        assert_eq!(Some(SpeedMode::LowSpeed), SpeedMode::from_repr(0));
        assert_eq!(Some(SpeedMode::HighSpeed), SpeedMode::from_repr(1));
        assert_eq!(None, SpeedMode::from_repr(2));
    }
}
