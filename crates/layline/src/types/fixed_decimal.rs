//! Fixed-point base-10 decimal (`i64` scaled by `10^8`), used on the market data hot path.
//!
//! Unlike binary floating point (`f32`/`f64`), every base-10 value with up to 8 fractional digits
//! is represented exactly with zero rounding error, while comparisons and addition/subtraction
//! compile to single-cycle 64-bit integer instructions.

use std::fmt::{Display, Formatter, Result as FormatResult};
use std::str::{FromStr, from_utf8};

use rust_decimal::Decimal;
use serde::de::{Error as DeError, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use thiserror::Error;

/// Eight fractional decimal digits (satoshi precision, matching Binance Spot SBE's `-8` scale).
pub const FIXED_DECIMAL_SCALE_EXPONENT: u32 = 8;
pub const FIXED_DECIMAL_SCALE: i64 = 100_000_000;
const MAX_POWER_OF_TEN_EXPONENT: u32 = 18;
const I64_MAX_MAGNITUDE: u64 = i64::MAX as u64;
const I64_MIN_MAGNITUDE: u64 = i64::MIN.unsigned_abs();
const POWERS_OF_TEN: [u64; (MAX_POWER_OF_TEN_EXPONENT as usize) + 1] = [
    1,
    10,
    100,
    1_000,
    10_000,
    100_000,
    1_000_000,
    10_000_000,
    100_000_000,
    1_000_000_000,
    10_000_000_000,
    100_000_000_000,
    1_000_000_000_000,
    10_000_000_000_000,
    100_000_000_000_000,
    1_000_000_000_000_000,
    10_000_000_000_000_000,
    100_000_000_000_000_000,
    1_000_000_000_000_000_000,
];

#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum FixedDecimalError {
    #[error("invalid fixed decimal format")]
    InvalidFormat,
    #[error("value has more than {FIXED_DECIMAL_SCALE_EXPONENT} fractional digits")]
    PrecisionLoss,
    #[error("value overflows 64-bit fixed decimal")]
    Overflow,
}

/// Exact base-10 fixed-point number storing `value * 10^8` in an `i64`.
///
/// Exact range: `[-92_233_720_368.54775808, 92_233_720_368.54775807]`.
#[repr(transparent)]
#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct FixedDecimal(i64);

impl FixedDecimal {
    pub const ZERO: Self = Self(0);
    pub const ONE: Self = Self(FIXED_DECIMAL_SCALE);
    pub const MIN: Self = Self(i64::MIN);
    pub const MAX: Self = Self(i64::MAX);

    pub const fn from_raw(raw: i64) -> Self {
        Self(raw)
    }

    pub const fn raw(self) -> i64 {
        self.0
    }

    pub const fn is_zero(self) -> bool {
        self.0 == 0
    }

    pub const fn is_positive(self) -> bool {
        self.0 > 0
    }

    pub const fn is_negative(self) -> bool {
        self.0 < 0
    }

    pub const fn from_i64(integer: i64) -> Result<Self, FixedDecimalError> {
        match integer.checked_mul(FIXED_DECIMAL_SCALE) {
            Some(raw) => Ok(Self(raw)),
            None => Err(FixedDecimalError::Overflow),
        }
    }

    pub const fn checked_add(self, other: Self) -> Option<Self> {
        match self.0.checked_add(other.0) {
            Some(raw) => Some(Self(raw)),
            None => None,
        }
    }

    pub const fn checked_sub(self, other: Self) -> Option<Self> {
        match self.0.checked_sub(other.0) {
            Some(raw) => Some(Self(raw)),
            None => None,
        }
    }

    pub const fn checked_neg(self) -> Option<Self> {
        match self.0.checked_neg() {
            Some(raw) => Some(Self(raw)),
            None => None,
        }
    }

    /// Exact conversion from `mantissa * 10^exponent`. Fails rather than silently truncating if
    /// non-zero digits fall beyond the 8th fractional place or if the result overflows `i64`.
    #[inline]
    pub fn from_mantissa_exponent(mantissa: i64, exponent: i8) -> Result<Self, FixedDecimalError> {
        if mantissa == 0 {
            return Ok(Self::ZERO);
        }
        let shift = i32::from(exponent) + FIXED_DECIMAL_SCALE_EXPONENT as i32;
        if shift == 0 {
            return Ok(Self(mantissa));
        }
        let negative = mantissa < 0;
        let magnitude = mantissa.unsigned_abs();
        if shift > 0 {
            let shift_unsigned = shift as usize;
            if shift_unsigned > MAX_POWER_OF_TEN_EXPONENT as usize {
                return Err(FixedDecimalError::Overflow);
            }
            let scaled = magnitude
                .checked_mul(POWERS_OF_TEN[shift_unsigned])
                .ok_or(FixedDecimalError::Overflow)?;
            return Self::from_signed_magnitude(negative, scaled);
        }
        let drop_digits = (-shift) as usize;
        if drop_digits > MAX_POWER_OF_TEN_EXPONENT as usize {
            return Err(FixedDecimalError::PrecisionLoss);
        }
        let divisor = POWERS_OF_TEN[drop_digits];
        if !magnitude.is_multiple_of(divisor) {
            return Err(FixedDecimalError::PrecisionLoss);
        }
        Self::from_signed_magnitude(negative, magnitude / divisor)
    }

    /// Zero-allocation exact ASCII decimal parser using pure 64-bit integer arithmetic.
    ///
    /// Trailing fractional zeros beyond 8 digits are accepted; any non-zero digit past the 8th
    /// fractional place fails with [`FixedDecimalError::PrecisionLoss`].
    #[inline]
    pub fn from_str_exact(text: &str) -> Result<Self, FixedDecimalError> {
        let bytes = text.as_bytes();
        if bytes.is_empty() {
            return Err(FixedDecimalError::InvalidFormat);
        }
        let (negative, mut index) = match bytes[0] {
            b'-' => (true, 1),
            b'+' => (false, 1),
            _ => (false, 0),
        };
        if index >= bytes.len() {
            return Err(FixedDecimalError::InvalidFormat);
        }

        let mut integer_part: u64 = 0;
        let mut saw_digit = false;
        while index < bytes.len() && bytes[index].is_ascii_digit() {
            saw_digit = true;
            let digit = u64::from(bytes[index] - b'0');
            integer_part = integer_part
                .checked_mul(10)
                .and_then(|value| value.checked_add(digit))
                .ok_or(FixedDecimalError::Overflow)?;
            index += 1;
        }

        let mut fractional_part: u64 = 0;
        let mut fractional_digits: usize = 0;
        if index < bytes.len() && bytes[index] == b'.' {
            index += 1;
            while index < bytes.len() && bytes[index].is_ascii_digit() {
                saw_digit = true;
                let digit = bytes[index] - b'0';
                if fractional_digits < FIXED_DECIMAL_SCALE_EXPONENT as usize {
                    fractional_part = fractional_part * 10 + u64::from(digit);
                    fractional_digits += 1;
                } else if digit != 0 {
                    return Err(FixedDecimalError::PrecisionLoss);
                }
                index += 1;
            }
        }

        if !saw_digit || index != bytes.len() {
            return Err(FixedDecimalError::InvalidFormat);
        }

        let remaining_scale = (FIXED_DECIMAL_SCALE_EXPONENT as usize) - fractional_digits;
        let fractional_scaled = fractional_part * POWERS_OF_TEN[remaining_scale];
        let scaled_unsigned = integer_part
            .checked_mul(FIXED_DECIMAL_SCALE as u64)
            .and_then(|value| value.checked_add(fractional_scaled))
            .ok_or(FixedDecimalError::Overflow)?;
        Self::from_signed_magnitude(negative, scaled_unsigned)
    }

    #[inline]
    const fn from_signed_magnitude(
        negative: bool,
        magnitude: u64,
    ) -> Result<Self, FixedDecimalError> {
        if negative {
            if magnitude > I64_MIN_MAGNITUDE {
                return Err(FixedDecimalError::Overflow);
            }
            Ok(Self(0_i64.wrapping_sub_unsigned(magnitude)))
        } else {
            if magnitude > I64_MAX_MAGNITUDE {
                return Err(FixedDecimalError::Overflow);
            }
            Ok(Self(magnitude as i64))
        }
    }

    pub fn to_decimal(self) -> Decimal {
        Decimal::from_i128_with_scale(i128::from(self.0), FIXED_DECIMAL_SCALE_EXPONENT).normalize()
    }
}

impl FromStr for FixedDecimal {
    type Err = FixedDecimalError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        Self::from_str_exact(text)
    }
}

impl TryFrom<Decimal> for FixedDecimal {
    type Error = FixedDecimalError;

    fn try_from(decimal: Decimal) -> Result<Self, Self::Error> {
        let normalized = decimal.normalize();
        let scale = normalized.scale();
        let mantissa = normalized.mantissa();
        if mantissa == 0 {
            return Ok(Self::ZERO);
        }
        if scale > FIXED_DECIMAL_SCALE_EXPONENT {
            let drop_digits = scale - FIXED_DECIMAL_SCALE_EXPONENT;
            if drop_digits > MAX_POWER_OF_TEN_EXPONENT {
                return Err(FixedDecimalError::PrecisionLoss);
            }
            let divisor = 10_i128.pow(drop_digits);
            if mantissa % divisor != 0 {
                return Err(FixedDecimalError::PrecisionLoss);
            }
            let raw = i64::try_from(mantissa / divisor).map_err(|_| FixedDecimalError::Overflow)?;
            return Ok(Self(raw));
        }
        let factor = 10_i128.pow(FIXED_DECIMAL_SCALE_EXPONENT - scale);
        let scaled = mantissa
            .checked_mul(factor)
            .ok_or(FixedDecimalError::Overflow)?;
        let raw = i64::try_from(scaled).map_err(|_| FixedDecimalError::Overflow)?;
        Ok(Self(raw))
    }
}

impl From<FixedDecimal> for Decimal {
    fn from(value: FixedDecimal) -> Self {
        value.to_decimal()
    }
}

impl Display for FixedDecimal {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FormatResult {
        let scale = u64::try_from(FIXED_DECIMAL_SCALE).expect("scale is positive");
        let negative = self.0 < 0;
        let magnitude = self.0.unsigned_abs();
        let integer = magnitude / scale;
        let mut fraction = magnitude % scale;
        if negative {
            formatter.write_str("-")?;
        }
        write!(formatter, "{integer}")?;
        if fraction == 0 {
            return Ok(());
        }
        let mut digits = [b'0'; FIXED_DECIMAL_SCALE_EXPONENT as usize];
        let mut end = digits.len();
        for index in (0..digits.len()).rev() {
            digits[index] = b'0' + (fraction % 10) as u8;
            fraction /= 10;
        }
        while end > 0 && digits[end - 1] == b'0' {
            end -= 1;
        }
        formatter.write_str(".")?;
        let fraction_str = from_utf8(&digits[..end]).expect("digits are ASCII");
        formatter.write_str(fraction_str)
    }
}

impl Serialize for FixedDecimal {
    fn serialize<SerializerType: Serializer>(
        &self,
        serializer: SerializerType,
    ) -> Result<SerializerType::Ok, SerializerType::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for FixedDecimal {
    fn deserialize<DeserializerType: Deserializer<'de>>(
        deserializer: DeserializerType,
    ) -> Result<Self, DeserializerType::Error> {
        struct FixedDecimalVisitor;

        impl Visitor<'_> for FixedDecimalVisitor {
            type Value = FixedDecimal;

            fn expecting(&self, formatter: &mut Formatter<'_>) -> FormatResult {
                formatter.write_str("a base-10 decimal string or integer")
            }

            fn visit_str<E: DeError>(self, value: &str) -> Result<Self::Value, E> {
                FixedDecimal::from_str_exact(value).map_err(E::custom)
            }

            fn visit_i64<E: DeError>(self, value: i64) -> Result<Self::Value, E> {
                FixedDecimal::from_i64(value).map_err(E::custom)
            }

            fn visit_u64<E: DeError>(self, value: u64) -> Result<Self::Value, E> {
                let signed = i64::try_from(value).map_err(E::custom)?;
                FixedDecimal::from_i64(signed).map_err(E::custom)
            }
        }

        deserializer.deserialize_any(FixedDecimalVisitor)
    }
}

#[cfg(test)]
mod tests {
    use rust_decimal::dec;

    use super::*;

    #[test]
    fn parses_exact_strings_and_formats_canonically() {
        for (input, expected_raw, expected_display) in [
            ("0", 0, "0"),
            ("-0.00000000", 0, "0"),
            ("1", 100_000_000, "1"),
            ("101.5", 10_150_000_000, "101.5"),
            ("80586.30000000", 8_058_630_000_000, "80586.3"),
            ("0.00000001", 1, "0.00000001"),
            ("0.00000001000", 1, "0.00000001"),
            ("-123.45600", -12_345_600_000, "-123.456"),
            ("-92233720368.54775808", i64::MIN, "-92233720368.54775808"),
            ("92233720368.54775807", i64::MAX, "92233720368.54775807"),
        ] {
            let parsed = FixedDecimal::from_str_exact(input).expect("valid input parses");
            assert_eq!(expected_raw, parsed.raw(), "{input}");
            assert_eq!(expected_display, parsed.to_string(), "{input}");
        }
    }

    #[test]
    fn rejects_invalid_precision_loss_and_overflow() {
        assert_eq!(
            Err(FixedDecimalError::InvalidFormat),
            FixedDecimal::from_str_exact("")
        );
        assert_eq!(
            Err(FixedDecimalError::InvalidFormat),
            FixedDecimal::from_str_exact("-")
        );
        assert_eq!(
            Err(FixedDecimalError::InvalidFormat),
            FixedDecimal::from_str_exact(".")
        );
        assert_eq!(
            Err(FixedDecimalError::InvalidFormat),
            FixedDecimal::from_str_exact("1.2.3")
        );
        assert_eq!(
            Err(FixedDecimalError::PrecisionLoss),
            FixedDecimal::from_str_exact("0.000000001")
        );
        assert_eq!(
            Err(FixedDecimalError::Overflow),
            FixedDecimal::from_str_exact("92233720368.54775808")
        );
    }

    #[test]
    fn mantissa_exponent_scales_both_ways_without_truncation() {
        assert_eq!(
            Ok(FixedDecimal::from_raw(150_000_000)),
            FixedDecimal::from_mantissa_exponent(15, -1)
        );
        assert_eq!(
            Ok(FixedDecimal::from_raw(150_000_000_000)),
            FixedDecimal::from_mantissa_exponent(15, 2)
        );
        assert_eq!(
            Ok(FixedDecimal::from_raw(1)),
            FixedDecimal::from_mantissa_exponent(10, -9)
        );
        assert_eq!(
            Err(FixedDecimalError::PrecisionLoss),
            FixedDecimal::from_mantissa_exponent(1, -9)
        );
        assert_eq!(
            Err(FixedDecimalError::Overflow),
            FixedDecimal::from_mantissa_exponent(i64::MAX, 1)
        );
    }

    #[test]
    fn round_trips_with_rust_decimal_and_json() {
        let fixed = FixedDecimal::try_from(dec!(80570.70)).expect("exact decimal converts");
        assert_eq!(dec!(80570.7), fixed.to_decimal());
        assert_eq!(
            Err(FixedDecimalError::PrecisionLoss),
            FixedDecimal::try_from(dec!(0.000000005))
        );
        let json = serde_json::to_string(&fixed).expect("serializes");
        assert_eq!("\"80570.7\"", json);
        let from_str: FixedDecimal = serde_json::from_str(&json).expect("deserializes string");
        assert_eq!(fixed, from_str);
        let from_int: FixedDecimal = serde_json::from_str("42").expect("deserializes integer");
        assert_eq!(FixedDecimal::from_raw(4_200_000_000), from_int);
    }
}
