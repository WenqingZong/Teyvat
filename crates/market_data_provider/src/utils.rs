//! Small helpers shared by the provider's modules.

use serde::Serialize;
use serde_json::ser::{PrettyFormatter, Serializer};

pub(crate) use layline::time::{Clock, RealClock};

/// Pretty JSON with four-space indentation, the style every logged JSON body uses.
pub(crate) fn to_pretty_json<T: Serialize>(value: &T) -> String {
    let formatter = PrettyFormatter::with_indent(b"    ");
    let mut bytes = Vec::new();
    let mut serializer = Serializer::with_formatter(&mut bytes, formatter);
    value
        .serialize(&mut serializer)
        .expect("a JSON value always serializes");
    String::from_utf8(bytes).expect("serde_json writes UTF-8")
}

#[cfg(test)]
pub(crate) mod tests {
    pub(crate) use layline::testing::MockClock;
}
