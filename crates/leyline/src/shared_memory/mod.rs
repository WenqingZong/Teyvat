//! Global SPMC fixed-slot Seqlock rings: the provider owns one writer per `RingKey`, and every
//! strategy maps the same ring read-only (`PROT_READ`) and filters locally to its subscribed
//! instruments.

#[cfg(not(target_os = "linux"))]
compile_error!("the shared-memory rings support Linux only");

mod reader;
mod ring_format;
mod writer;

pub use reader::{MarketDataReader, PollOutcome};
pub use writer::MarketDataWriter;
