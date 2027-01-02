//! Merging fills into one. Accumulates in `i128` fixed-point arithmetic so merging allocates
//! nothing and never overflows `i64` during multiplication.

use anyhow::{Context, Result};

use leyline::types::FixedDecimal;

/// Fills added one by one, read back as a single fill: their total size at their volume-weighted
/// average price.
#[derive(Clone, Copy, Debug, Default)]
pub struct VolumeWeightedAveragePrice {
    /// Sum of `price.raw() * size.raw()`, scaled by `10^16`.
    notional_scaled: i128,
    /// Sum of `size.raw()`, scaled by `10^8`.
    size_scaled: i128,
}

impl VolumeWeightedAveragePrice {
    /// Fails only on `i128` / `i64` overflow, which no real fill reaches.
    pub fn add(&mut self, price: FixedDecimal, size: FixedDecimal) -> Result<()> {
        let fill_notional = i128::from(price.raw())
            .checked_mul(i128::from(size.raw()))
            .context("notional overflows i128")?;
        self.notional_scaled = self
            .notional_scaled
            .checked_add(fill_notional)
            .context("notional sum overflows i128")?;
        let new_size = self
            .size_scaled
            .checked_add(i128::from(size.raw()))
            .context("size sum overflows i128")?;
        i64::try_from(new_size).context("size overflows FixedDecimal")?;
        self.size_scaled = new_size;
        Ok(())
    }

    pub fn size(&self) -> FixedDecimal {
        FixedDecimal::from_raw(
            i64::try_from(self.size_scaled).expect("size is checked to fit i64 in add"),
        )
    }

    /// Rounded to the nearest `10^-8`; `None` while the total size is zero.
    pub fn price(&self) -> Option<FixedDecimal> {
        if self.size_scaled == 0 {
            return None;
        }
        let half = self.size_scaled / 2;
        let rounded = if self.notional_scaled >= 0 {
            self.notional_scaled.checked_add(half)? / self.size_scaled
        } else {
            self.notional_scaled.checked_sub(half)? / self.size_scaled
        };
        i64::try_from(rounded).ok().map(FixedDecimal::from_raw)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixed(text: &str) -> FixedDecimal {
        text.parse().expect("valid test fixed decimal")
    }

    #[test]
    fn fills_are_weighted_by_size() {
        let mut average = VolumeWeightedAveragePrice::default();
        average.add(fixed("100"), fixed("1")).expect("no overflow");
        average.add(fixed("103"), fixed("2")).expect("no overflow");
        assert_eq!(fixed("3"), average.size());
        assert_eq!(Some(fixed("102")), average.price());
    }

    #[test]
    fn a_single_fill_keeps_its_price() {
        let mut average = VolumeWeightedAveragePrice::default();
        average
            .add(fixed("74547.6"), fixed("0.024"))
            .expect("no overflow");
        assert_eq!(fixed("0.024"), average.size());
        assert_eq!(Some(fixed("74547.6")), average.price());
    }

    #[test]
    fn no_size_has_no_price() {
        let mut average = VolumeWeightedAveragePrice::default();
        assert_eq!(None, average.price());
        average
            .add(fixed("100"), FixedDecimal::ZERO)
            .expect("no overflow");
        assert_eq!(None, average.price());
    }

    #[test]
    fn overflow_is_an_error() {
        let mut average = VolumeWeightedAveragePrice::default();
        average
            .add(FixedDecimal::ONE, FixedDecimal::MAX)
            .expect("no overflow");
        assert!(average.add(FixedDecimal::ZERO, FixedDecimal::ONE).is_err());
    }
}
