//! Global SPMC fixed-slot Seqlock rings: the provider owns one writer per `RingKey`, and every
//! strategy maps the same ring read-only (`PROT_READ`) and filters locally to its subscribed
//! instruments.

mod reader;
mod ring_format;
mod writer;

pub use reader::MarketDataReader;
pub use writer::MarketDataWriter;
