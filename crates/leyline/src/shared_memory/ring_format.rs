//! Layout and UB-free word codec of one global SPMC fixed-slot Seqlock ring file.
//!
//! ```text
//! File layout (total length = 128 + 8 MiB):
//!
//! offset 0                64                   128                                    128 + 8 MiB
//!        +----------------+--------------------+--------------------------------------+
//!        | RingHeader CL0 | RingHeader CL1     | Slots: RING_DATA_CAPACITY (8 MiB)    |
//!        | (64 B)         | (64 B)             | slot_count fixed cache-line slots    |
//!        +----------------+--------------------+--------------------------------------+
//!        |<-------- HEADER_SIZE (128 B) ------>|
//!
//! RingHeader Cache Line 0 (bytes 0..64; metadata + epoch polled by readers):
//!
//!        0        8             16          24           28          32     33         34         64
//!        +--------+-------------+-----------+------------+-----------+------+----------+----------+
//!        | magic  | layout_     | epoch     | slot_      | slot_     | type | speed_   | _pad0    |
//!        | [u8;8] | fingerprint | AtomicU64 | stride     | count     | u8   | mode     | [u8;30]  |
//!        |MDPRING1| u64         |           | u32        | u32       | 1..7 | AtomicU8 |          |
//!        |        |             |           |            |           |      | 0 low    |          |
//!        |        |             |           |            |           |      | 1 high   |          |
//!        +--------+-------------+-----------+------------+-----------+------+----------+----------+
//!
//! RingHeader Cache Line 1 (bytes 64..128; isolated from CL0 to prevent false sharing):
//!
//!        64                      72                                                               128
//!        +-----------------------+----------------------------------------------------------------+
//!        | published_sequence    | _pad1                                                          |
//!        | AtomicU64             | [u8;56]                                                        |
//!        +-----------------------+----------------------------------------------------------------+
//!
//! Each slot (offset = 128 + slot_index * slot_stride, slot_index = (seq - 1) & (slot_count - 1)):
//!
//!        0                    8             16                 24              80                   slot_stride
//!        +--------------------+-------------+------------------+---------------+--------------------+--------+
//!        | version: AtomicU64 | word[0]     | word[1]          | word[2..9]    | word[9..N]         | pad to |
//!        | odd  = writing     | packed      | exchange_time_ns | LatencyMetric | type-specific      | cache  |
//!        | even = committed   | Instrument  | (0 = None)       | (7 x u64)     | payload words      | line   |
//!        +--------------------+-------------+------------------+---------------+--------------------+--------+
//!        |<------ 8 B ------->|<----------------- payload_words * 8 B (AtomicU64) ----------------->|
//!
//! Slot geometry by MarketDataType (slot_count = 8 MiB / slot_stride, always a power of two):
//!        type 1 Bbo            : stride 128 B, 65536 slots, 14 words (112 B)
//!        type 2 Trade          : stride 128 B, 65536 slots, 13 words (104 B)
//!        type 3 AggregateTrade : stride 128 B, 65536 slots, 13 words (104 B)
//!        type 4 OrderBook      : stride 512 B, 16384 slots, 51 words (408 B)
//!        type 5 MarkPrice      : stride 128 B, 65536 slots, 10 words ( 80 B)
//!        type 6 IndexPrice     : stride 128 B, 65536 slots, 10 words ( 80 B)
//!        type 7 Kline          : stride 256 B, 32768 slots, 17 words (136 B)
//! ```
//!
//! All shared-memory accesses go through raw pointers and `AtomicU64` operations; neither the
//! writer nor any reader ever forms `&[u8]` or `&mut [u8]` over mapped shared memory, eliminating
//! aliasing UB and torn-read data-race UB on overrun.

use std::fs::File;
use std::io::{Error as IoError, Result as IoResult};
use std::mem::{align_of, offset_of, size_of};
use std::num::NonZeroU64;
use std::os::fd::AsRawFd;
use std::ptr::{NonNull, null_mut};
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};

use anyhow::{Result, anyhow, ensure};
use strum::EnumCount;

use crate::types::{
    Bbo, Currency, Exchange, FIXED_DECIMAL_SCALE, FixedDecimal, Instrument, Kline, LatencyMetric,
    MarketData, MarketDataType, ORDER_BOOK_DEPTH, OrderBook, Price, PriceLevel, Side, SpeedMode,
    Trade, UnderlyingType,
};

pub(super) const CACHE_LINE_SIZE: usize = 64;
pub(super) const HEADER_SIZE: usize = 128;
/// 8 MiB of slot storage per ring; pre-allocated via `posix_fallocate` and `MAP_POPULATE`.
pub(super) const RING_DATA_CAPACITY: usize = 1 << 23;
pub(super) const RING_MAGIC: [u8; 8] = *b"MDPRING1";
pub(super) const SLOT_VERSION_BYTES: usize = size_of::<AtomicU64>();

const SMALL_SLOT_STRIDE: usize = 128;
const KLINE_SLOT_STRIDE: usize = 256;
const ORDER_BOOK_SLOT_STRIDE: usize = 512;

const BBO_PAYLOAD_WORDS: usize = 14;
const TRADE_PAYLOAD_WORDS: usize = 13;
const PRICE_PAYLOAD_WORDS: usize = 10;
const KLINE_PAYLOAD_WORDS: usize = 17;
const ORDER_BOOK_PAYLOAD_WORDS: usize = 11 + (ORDER_BOOK_DEPTH as usize) * 4;
pub(super) const MAX_PAYLOAD_WORDS: usize = ORDER_BOOK_PAYLOAD_WORDS;

/// Fixed 128-byte (two cache lines) ring header at offset 0 of every ring file.
///
/// Cache Line 0 (`0..64`) holds the immutable metadata plus `epoch`; readers poll `epoch` every
/// poll. Cache Line 1 (`64..128`) isolates `published_sequence`, which the writer stores for every
/// message, so that store cannot false-share with the readers' `epoch` loads.
#[repr(C, align(64))]
pub(super) struct RingHeader {
    pub(super) magic: [u8; 8],
    pub(super) layout_fingerprint: u64,
    pub(super) epoch: AtomicU64,
    pub(super) slot_stride: u32,
    pub(super) slot_count: u32,
    pub(super) market_data_type: u8,
    pub(super) speed_mode: AtomicU8,
    pub(super) _pad0: [u8; 30],
    pub(super) published_sequence: AtomicU64,
    pub(super) _pad1: [u8; 56],
}

const _: () = {
    assert!(size_of::<RingHeader>() == HEADER_SIZE);
    assert!(align_of::<RingHeader>() == CACHE_LINE_SIZE);
    assert!(offset_of!(RingHeader, epoch) < CACHE_LINE_SIZE);
    assert!(offset_of!(RingHeader, published_sequence) == CACHE_LINE_SIZE);
    assert!(SLOT_VERSION_BYTES + BBO_PAYLOAD_WORDS * 8 <= SMALL_SLOT_STRIDE);
    assert!(SLOT_VERSION_BYTES + TRADE_PAYLOAD_WORDS * 8 <= SMALL_SLOT_STRIDE);
    assert!(SLOT_VERSION_BYTES + PRICE_PAYLOAD_WORDS * 8 <= SMALL_SLOT_STRIDE);
    assert!(SLOT_VERSION_BYTES + KLINE_PAYLOAD_WORDS * 8 <= KLINE_SLOT_STRIDE);
    assert!(SLOT_VERSION_BYTES + ORDER_BOOK_PAYLOAD_WORDS * 8 <= ORDER_BOOK_SLOT_STRIDE);
};

/// Static geometry and compile-time ABI fingerprint of one ring type.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct RingSpec {
    pub(super) market_data_type: MarketDataType,
    pub(super) slot_stride: usize,
    pub(super) slot_count: usize,
    pub(super) payload_words: usize,
    pub(super) layout_fingerprint: u64,
}

impl RingSpec {
    pub(super) const fn for_type(market_data_type: MarketDataType) -> Self {
        let (slot_stride, payload_words, rust_size, rust_align) = match market_data_type {
            MarketDataType::Bbo => (
                SMALL_SLOT_STRIDE,
                BBO_PAYLOAD_WORDS,
                size_of::<Bbo>(),
                align_of::<Bbo>(),
            ),
            MarketDataType::Trade | MarketDataType::AggregateTrade => (
                SMALL_SLOT_STRIDE,
                TRADE_PAYLOAD_WORDS,
                size_of::<Trade>(),
                align_of::<Trade>(),
            ),
            MarketDataType::OrderBook => (
                ORDER_BOOK_SLOT_STRIDE,
                ORDER_BOOK_PAYLOAD_WORDS,
                size_of::<OrderBook>(),
                align_of::<OrderBook>(),
            ),
            MarketDataType::MarkPrice | MarketDataType::IndexPrice => (
                SMALL_SLOT_STRIDE,
                PRICE_PAYLOAD_WORDS,
                size_of::<Price>(),
                align_of::<Price>(),
            ),
            MarketDataType::Kline => (
                KLINE_SLOT_STRIDE,
                KLINE_PAYLOAD_WORDS,
                size_of::<Kline>(),
                align_of::<Kline>(),
            ),
        };
        let slot_count = RING_DATA_CAPACITY / slot_stride;
        assert!(slot_stride.is_multiple_of(CACHE_LINE_SIZE));
        assert!(slot_count.is_power_of_two());
        let layout_fingerprint = compute_layout_fingerprint(
            market_data_type as u8,
            slot_stride,
            slot_count,
            payload_words,
            rust_size,
            rust_align,
        );
        Self {
            market_data_type,
            slot_stride,
            slot_count,
            payload_words,
            layout_fingerprint,
        }
    }

    pub(super) const fn file_length(&self) -> usize {
        HEADER_SIZE + self.slot_stride * self.slot_count
    }

    pub(super) const fn slot_mask(&self) -> usize {
        self.slot_count - 1
    }
}

// FIXME: This fingerprint covers type sizes, enum counts, and ring geometry, not the field order
// or field types of the hand-written word codec. A codec change that keeps the same word count is
// not detected. Low priority: layout changes are deployed with a full restart; hash the codec
// schema or keep an explicit wire version if that assumption stops holding.
/// Compile-time FNV-1a mix of the current geometry and type facts; see the FIXME above.
const fn compute_layout_fingerprint(
    market_data_type: u8,
    slot_stride: usize,
    slot_count: usize,
    payload_words: usize,
    rust_size: usize,
    rust_align: usize,
) -> u64 {
    const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
    const FNV_PRIME: u64 = 0x0100_0000_01b3;

    const fn mix(mut hash: u64, value: u64) -> u64 {
        let bytes = value.to_le_bytes();
        let mut index = 0;
        while index < 8 {
            hash ^= bytes[index] as u64;
            hash = hash.wrapping_mul(FNV_PRIME);
            index += 1;
        }
        hash
    }

    let mut hash = FNV_OFFSET_BASIS;
    hash = mix(hash, market_data_type as u64);
    hash = mix(hash, slot_stride as u64);
    hash = mix(hash, slot_count as u64);
    hash = mix(hash, payload_words as u64);
    hash = mix(hash, rust_size as u64);
    hash = mix(hash, rust_align as u64);
    hash = mix(hash, Currency::COUNT as u64);
    hash = mix(hash, Exchange::COUNT as u64);
    hash = mix(hash, UnderlyingType::COUNT as u64);
    hash = mix(hash, ORDER_BOOK_DEPTH as u64);
    hash = mix(hash, FIXED_DECIMAL_SCALE as u64);
    hash
}

/// Raw POSIX `mmap` handle that owns the backing `File` (keeping any `flock` held until drop) and
/// never exposes `&[u8]` or `&mut [u8]` over shared memory.
pub(super) struct RawMmap {
    base: NonNull<u8>,
    length: usize,
    _file: File,
}

impl RawMmap {
    pub(super) fn map_read_write(file: File, length: usize) -> IoResult<Self> {
        allocate_backing_pages(&file, length)?;
        Self::map(file, length, libc::PROT_READ | libc::PROT_WRITE)
    }

    pub(super) fn map_read_only(file: File, length: usize) -> IoResult<Self> {
        Self::map(file, length, libc::PROT_READ)
    }

    fn map(file: File, length: usize, protection: libc::c_int) -> IoResult<Self> {
        let pointer = unsafe {
            libc::mmap(
                null_mut(),
                length,
                protection,
                libc::MAP_SHARED | libc::MAP_POPULATE,
                file.as_raw_fd(),
                0,
            )
        };
        if pointer == libc::MAP_FAILED {
            return Err(IoError::last_os_error());
        }
        let base = NonNull::new(pointer.cast::<u8>()).expect("successful mmap is non-null");
        Ok(Self {
            base,
            length,
            _file: file,
        })
    }

    pub(super) fn header_ptr(&self) -> *const RingHeader {
        self.base.as_ptr().cast::<RingHeader>()
    }

    pub(super) fn header_mut_ptr(&self) -> *mut RingHeader {
        self.base.as_ptr().cast::<RingHeader>()
    }

    pub(super) fn slot_ptr(&self, spec: &RingSpec, slot_index: usize) -> *mut u8 {
        debug_assert!(slot_index < spec.slot_count);
        let offset = HEADER_SIZE + slot_index * spec.slot_stride;
        debug_assert!(offset + spec.slot_stride <= self.length);
        unsafe { self.base.as_ptr().add(offset) }
    }
}

impl Drop for RawMmap {
    fn drop(&mut self) {
        unsafe {
            libc::munmap(self.base.as_ptr().cast(), self.length);
        }
    }
}

/// Commits physical backing pages up front so hot-path touches never fault or trigger `SIGBUS`.
fn allocate_backing_pages(file: &File, length: usize) -> IoResult<()> {
    let length =
        libc::off_t::try_from(length).map_err(|_| IoError::other("ring length overflows off_t"))?;
    let error_code = unsafe { libc::posix_fallocate(file.as_raw_fd(), 0, length) };
    if error_code != 0 {
        return Err(IoError::from_raw_os_error(error_code));
    }
    Ok(())
}

/// Acquires a non-blocking exclusive advisory lock on `file`, preventing dual writers.
pub(super) fn lock_exclusive_nonblocking(file: &File) -> IoResult<()> {
    let result = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if result == 0 {
        Ok(())
    } else {
        Err(IoError::last_os_error())
    }
}

/// Reads and validates the ring's operating mode from `header`.
pub(super) fn header_speed_mode(header: *const RingHeader) -> Result<SpeedMode> {
    let raw_mode = unsafe { (*header).speed_mode.load(Ordering::Acquire) };
    SpeedMode::from_repr(raw_mode)
        .ok_or_else(|| anyhow!("ring holds invalid speed mode code {raw_mode}"))
}

/// Validates immutable header fields and operating mode against `spec` via raw pointer reads (no
/// `&[u8]` slice).
pub(super) fn header_matches_spec(
    header: *const RingHeader,
    spec: &RingSpec,
    expected_speed_mode: SpeedMode,
) -> Result<()> {
    let (magic, fingerprint, slot_stride, slot_count, market_data_type) = unsafe {
        (
            (*header).magic,
            (*header).layout_fingerprint,
            (*header).slot_stride,
            (*header).slot_count,
            (*header).market_data_type,
        )
    };
    ensure!(magic == RING_MAGIC, "ring header lacks the MDPRING1 magic");
    let expected_type = spec.market_data_type as u8;
    ensure!(
        market_data_type == expected_type,
        "ring holds market data type code {market_data_type}, expected {expected_type}"
    );
    let expected_stride = spec.slot_stride;
    let expected_count = spec.slot_count;
    ensure!(
        slot_stride as usize == expected_stride && slot_count as usize == expected_count,
        "ring geometry ({slot_stride} x {slot_count}) does not match expected ({expected_stride} x {expected_count})"
    );
    ensure!(
        fingerprint == spec.layout_fingerprint,
        "ring layout fingerprint mismatch (binary ABI changed; restart provider to reinitialize)"
    );
    let actual_speed_mode = header_speed_mode(header)?;
    ensure!(
        actual_speed_mode == expected_speed_mode,
        "ring runs in {actual_speed_mode} mode, expected {expected_speed_mode}"
    );
    Ok(())
}

pub(super) fn pack_instrument(instrument: Instrument) -> u64 {
    u64::from(instrument.exchange as u8)
        | (u64::from(instrument.underlying_type as u8) << 8)
        | (u64::from(instrument.base as u16) << 16)
        | (u64::from(instrument.quote as u16) << 32)
}

fn write_latency(dst: &mut [u64], latency: LatencyMetric) {
    dst[0] = latency.kernel_receive_wall_time_nanoseconds.get();
    dst[1] = latency.kernel_receive_time_nanoseconds.get();
    dst[2] = latency.user_space_receive_time_nanoseconds.get();
    dst[3] = latency.decode_start_time_nanoseconds.get();
    dst[4] = latency.tls_decoded_time_nanoseconds.get();
    dst[5] = latency.parsed_time_nanoseconds.get();
    dst[6] = latency.write_time_nanoseconds.get();
}

fn read_latency(src: &[u64]) -> Result<LatencyMetric> {
    Ok(LatencyMetric {
        kernel_receive_wall_time_nanoseconds: nonzero(
            src[0],
            "kernel_receive_wall_time_nanoseconds",
        )?,
        kernel_receive_time_nanoseconds: nonzero(src[1], "kernel_receive_time_nanoseconds")?,
        user_space_receive_time_nanoseconds: nonzero(
            src[2],
            "user_space_receive_time_nanoseconds",
        )?,
        decode_start_time_nanoseconds: nonzero(src[3], "decode_start_time_nanoseconds")?,
        tls_decoded_time_nanoseconds: nonzero(src[4], "tls_decoded_time_nanoseconds")?,
        parsed_time_nanoseconds: nonzero(src[5], "parsed_time_nanoseconds")?,
        write_time_nanoseconds: nonzero(src[6], "write_time_nanoseconds")?,
    })
}

fn nonzero(value: u64, field: &str) -> Result<NonZeroU64> {
    NonZeroU64::new(value).ok_or_else(|| anyhow!("zero {field} in ring payload"))
}

/// Encodes `data` (with `write_time_nanoseconds` stamped) into `words`, returning the word count.
#[inline]
pub(super) fn encode_market_data(
    data: &MarketData,
    write_time_nanoseconds: NonZeroU64,
    words: &mut [u64; MAX_PAYLOAD_WORDS],
) -> usize {
    match *data {
        MarketData::Bbo(mut bbo) => {
            bbo.latency_metric.record_write(write_time_nanoseconds);
            words[0] = pack_instrument(bbo.instrument);
            words[1] = bbo.exchange_time_nanoseconds.map_or(0, NonZeroU64::get);
            write_latency(&mut words[2..9], bbo.latency_metric);
            words[9] = bbo.ask_price.raw() as u64;
            words[10] = bbo.ask_size.raw() as u64;
            words[11] = bbo.bid_price.raw() as u64;
            words[12] = bbo.bid_size.raw() as u64;
            words[13] = bbo.sequence;
            BBO_PAYLOAD_WORDS
        }
        MarketData::Trade(mut trade) | MarketData::AggregateTrade(mut trade) => {
            trade.latency_metric.record_write(write_time_nanoseconds);
            words[0] = pack_instrument(trade.instrument);
            words[1] = trade.exchange_time_nanoseconds.map_or(0, NonZeroU64::get);
            write_latency(&mut words[2..9], trade.latency_metric);
            words[9] = trade.price.raw() as u64;
            words[10] = trade.size.raw() as u64;
            words[11] = u64::from(trade.taker_side as u8);
            words[12] = trade.sequence;
            TRADE_PAYLOAD_WORDS
        }
        MarketData::OrderBook(mut order_book) => {
            order_book
                .latency_metric
                .record_write(write_time_nanoseconds);
            words[0] = pack_instrument(order_book.instrument);
            words[1] = order_book
                .exchange_time_nanoseconds
                .map_or(0, NonZeroU64::get);
            write_latency(&mut words[2..9], order_book.latency_metric);
            words[9] = u64::from(order_book.bid_count) | (u64::from(order_book.ask_count) << 8);
            words[10] = order_book.sequence;
            let mut offset = 11;
            for level in order_book.bid_levels {
                words[offset] = level.price.raw() as u64;
                words[offset + 1] = level.size.raw() as u64;
                offset += 2;
            }
            for level in order_book.ask_levels {
                words[offset] = level.price.raw() as u64;
                words[offset + 1] = level.size.raw() as u64;
                offset += 2;
            }
            ORDER_BOOK_PAYLOAD_WORDS
        }
        MarketData::MarkPrice(mut price) | MarketData::IndexPrice(mut price) => {
            price.latency_metric.record_write(write_time_nanoseconds);
            words[0] = pack_instrument(price.instrument);
            words[1] = price.exchange_time_nanoseconds.get();
            write_latency(&mut words[2..9], price.latency_metric);
            words[9] = price.price.raw() as u64;
            PRICE_PAYLOAD_WORDS
        }
        MarketData::Kline(mut kline) => {
            kline.latency_metric.record_write(write_time_nanoseconds);
            words[0] = pack_instrument(kline.instrument);
            words[1] = kline.exchange_time_nanoseconds.map_or(0, NonZeroU64::get);
            write_latency(&mut words[2..9], kline.latency_metric);
            words[9] = kline.open_time_nanoseconds.get();
            words[10] = kline.close_time_nanoseconds.get();
            words[11] = kline.open_price.raw() as u64;
            words[12] = kline.high_price.raw() as u64;
            words[13] = kline.low_price.raw() as u64;
            words[14] = kline.close_price.raw() as u64;
            words[15] = kline.base_volume.raw() as u64;
            words[16] = kline.quote_volume.raw() as u64;
            KLINE_PAYLOAD_WORDS
        }
    }
}

/// Decodes a consistent snapshot of `words` (after seqlock verification) into [`MarketData`].
#[inline]
pub(super) fn decode_market_data(
    market_data_type: MarketDataType,
    instrument: Instrument,
    words: &[u64; MAX_PAYLOAD_WORDS],
) -> Result<MarketData> {
    let latency_metric = read_latency(&words[2..9])?;
    match market_data_type {
        MarketDataType::Bbo => Ok(MarketData::Bbo(Bbo {
            instrument,
            exchange_time_nanoseconds: NonZeroU64::new(words[1]),
            latency_metric,
            ask_price: FixedDecimal::from_raw(words[9] as i64),
            ask_size: FixedDecimal::from_raw(words[10] as i64),
            bid_price: FixedDecimal::from_raw(words[11] as i64),
            bid_size: FixedDecimal::from_raw(words[12] as i64),
            sequence: words[13],
        })),
        MarketDataType::Trade | MarketDataType::AggregateTrade => {
            let taker_side = Side::from_repr((words[11] & 0xFF) as u8)
                .ok_or_else(|| anyhow!("invalid taker side code in ring payload"))?;
            let trade = Trade {
                instrument,
                exchange_time_nanoseconds: NonZeroU64::new(words[1]),
                latency_metric,
                price: FixedDecimal::from_raw(words[9] as i64),
                size: FixedDecimal::from_raw(words[10] as i64),
                taker_side,
                sequence: words[12],
            };
            if market_data_type == MarketDataType::Trade {
                Ok(MarketData::Trade(trade))
            } else {
                Ok(MarketData::AggregateTrade(trade))
            }
        }
        MarketDataType::OrderBook => {
            let bid_count = (words[9] & 0xFF) as u8;
            let ask_count = ((words[9] >> 8) & 0xFF) as u8;
            ensure!(
                bid_count <= ORDER_BOOK_DEPTH && ask_count <= ORDER_BOOK_DEPTH,
                "invalid order book counts ({bid_count}, {ask_count})"
            );
            let mut bid_levels = [PriceLevel::EMPTY; ORDER_BOOK_DEPTH as usize];
            let mut ask_levels = [PriceLevel::EMPTY; ORDER_BOOK_DEPTH as usize];
            let mut offset = 11;
            for level in &mut bid_levels {
                level.price = FixedDecimal::from_raw(words[offset] as i64);
                level.size = FixedDecimal::from_raw(words[offset + 1] as i64);
                offset += 2;
            }
            for level in &mut ask_levels {
                level.price = FixedDecimal::from_raw(words[offset] as i64);
                level.size = FixedDecimal::from_raw(words[offset + 1] as i64);
                offset += 2;
            }
            Ok(MarketData::OrderBook(OrderBook {
                instrument,
                exchange_time_nanoseconds: NonZeroU64::new(words[1]),
                latency_metric,
                bid_levels,
                ask_levels,
                bid_count,
                ask_count,
                sequence: words[10],
            }))
        }
        MarketDataType::MarkPrice | MarketDataType::IndexPrice => {
            let price = Price {
                instrument,
                exchange_time_nanoseconds: nonzero(words[1], "exchange_time_nanoseconds")?,
                latency_metric,
                price: FixedDecimal::from_raw(words[9] as i64),
            };
            if market_data_type == MarketDataType::MarkPrice {
                Ok(MarketData::MarkPrice(price))
            } else {
                Ok(MarketData::IndexPrice(price))
            }
        }
        MarketDataType::Kline => Ok(MarketData::Kline(Kline {
            instrument,
            exchange_time_nanoseconds: NonZeroU64::new(words[1]),
            latency_metric,
            open_time_nanoseconds: nonzero(words[9], "open_time_nanoseconds")?,
            close_time_nanoseconds: nonzero(words[10], "close_time_nanoseconds")?,
            open_price: FixedDecimal::from_raw(words[11] as i64),
            high_price: FixedDecimal::from_raw(words[12] as i64),
            low_price: FixedDecimal::from_raw(words[13] as i64),
            close_price: FixedDecimal::from_raw(words[14] as i64),
            base_volume: FixedDecimal::from_raw(words[15] as i64),
            quote_volume: FixedDecimal::from_raw(words[16] as i64),
        })),
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use strum::IntoEnumIterator;

    use super::*;
    use crate::testing::{
        test_bbo, test_instrument, test_kline, test_order_book, test_price, test_trade,
    };

    fn instrument() -> Instrument {
        test_instrument(
            Exchange::Binance,
            Currency::Btc,
            Currency::Usdt,
            UnderlyingType::Perpetual,
        )
    }

    fn exchange_time_nanoseconds() -> NonZeroU64 {
        NonZeroU64::new(1_234_567_890).expect("the test exchange time is not zero")
    }

    fn with_exchange_time(mut data: MarketData, exchange_time: NonZeroU64) -> MarketData {
        match &mut data {
            MarketData::Bbo(bbo) => bbo.exchange_time_nanoseconds = Some(exchange_time),
            MarketData::Trade(trade) | MarketData::AggregateTrade(trade) => {
                trade.exchange_time_nanoseconds = Some(exchange_time);
            }
            MarketData::OrderBook(order_book) => {
                order_book.exchange_time_nanoseconds = Some(exchange_time);
            }
            MarketData::Kline(kline) => kline.exchange_time_nanoseconds = Some(exchange_time),
            MarketData::MarkPrice(_) | MarketData::IndexPrice(_) => {}
        }
        data
    }

    fn record_write_time(data: &mut MarketData, write_time: NonZeroU64) {
        match data {
            MarketData::Bbo(bbo) => bbo.latency_metric.record_write(write_time),
            MarketData::Trade(trade) | MarketData::AggregateTrade(trade) => {
                trade.latency_metric.record_write(write_time);
            }
            MarketData::OrderBook(order_book) => {
                order_book.latency_metric.record_write(write_time);
            }
            MarketData::MarkPrice(price) | MarketData::IndexPrice(price) => {
                price.latency_metric.record_write(write_time);
            }
            MarketData::Kline(kline) => kline.latency_metric.record_write(write_time),
        }
    }

    fn assert_round_trip(market_data_type: MarketDataType, data: MarketData) {
        let write_time = NonZeroU64::new(u64::MAX).expect("u64::MAX is not zero");
        let mut words = [0_u64; MAX_PAYLOAD_WORDS];
        let word_count = encode_market_data(&data, write_time, &mut words);
        let spec = RingSpec::for_type(market_data_type);
        assert_eq!(spec.payload_words, word_count);

        let instrument = data.topic().instrument;
        let decoded = decode_market_data(market_data_type, instrument, &words)
            .expect("data encoded by the word codec must decode");
        let mut expected = data;
        record_write_time(&mut expected, write_time);
        assert_eq!(expected, decoded);
    }

    #[test]
    fn each_market_data_type_has_distinct_fingerprint_and_valid_geometry() {
        let mut fingerprints = Vec::new();
        for market_data_type in MarketDataType::iter() {
            let spec = RingSpec::for_type(market_data_type);
            assert!(spec.slot_stride.is_multiple_of(CACHE_LINE_SIZE));
            assert!(spec.slot_count.is_power_of_two());
            assert!(SLOT_VERSION_BYTES + spec.payload_words * 8 <= spec.slot_stride);
            assert!(
                !fingerprints.contains(&spec.layout_fingerprint),
                "duplicate fingerprint for {market_data_type}"
            );
            fingerprints.push(spec.layout_fingerprint);
        }
    }

    #[test]
    fn bbo_round_trips_through_the_word_codec() {
        let data = with_exchange_time(
            MarketData::Bbo(test_bbo(instrument(), 7)),
            exchange_time_nanoseconds(),
        );
        assert_round_trip(MarketDataType::Bbo, data);
    }

    #[test]
    fn trade_round_trips_through_the_word_codec() {
        let data = with_exchange_time(
            MarketData::Trade(test_trade(instrument(), 8)),
            exchange_time_nanoseconds(),
        );
        assert_round_trip(MarketDataType::Trade, data);
    }

    #[test]
    fn aggregate_trade_round_trips_through_the_word_codec() {
        let data = with_exchange_time(
            MarketData::AggregateTrade(test_trade(instrument(), 9)),
            exchange_time_nanoseconds(),
        );
        assert_round_trip(MarketDataType::AggregateTrade, data);
    }

    #[test]
    fn order_book_round_trips_through_the_word_codec() {
        let data = with_exchange_time(
            MarketData::OrderBook(test_order_book(instrument(), 10)),
            exchange_time_nanoseconds(),
        );
        assert_round_trip(MarketDataType::OrderBook, data);
    }

    #[test]
    fn mark_price_round_trips_through_the_word_codec() {
        let data = MarketData::MarkPrice(test_price(instrument()));
        assert_round_trip(MarketDataType::MarkPrice, data);
    }

    #[test]
    fn index_price_round_trips_through_the_word_codec() {
        let data = MarketData::IndexPrice(test_price(instrument()));
        assert_round_trip(MarketDataType::IndexPrice, data);
    }

    #[test]
    fn kline_round_trips_through_the_word_codec() {
        let data = with_exchange_time(
            MarketData::Kline(test_kline(
                instrument(),
                NonZeroU64::new(1_000).expect("a bar opens after the epoch"),
            )),
            exchange_time_nanoseconds(),
        );
        assert_round_trip(MarketDataType::Kline, data);
    }
}
