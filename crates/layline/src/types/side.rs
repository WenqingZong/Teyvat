use strum::FromRepr;

#[derive(Clone, Copy, Debug, Eq, FromRepr, PartialEq)]
#[repr(u8)]
pub enum Side {
    Buy,
    Sell,
}
