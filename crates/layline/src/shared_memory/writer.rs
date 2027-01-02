use std::cell::Cell;
use std::fs::{OpenOptions, create_dir_all};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering, fence};

use anyhow::{Context, Result};

use super::ring_format::{
    MAX_PAYLOAD_WORDS, RING_MAGIC, RawMmap, RingSpec, SLOT_VERSION_BYTES, encode_market_data,
    header_matches_spec, lock_exclusive_nonblocking,
};
use crate::time::get_monotonic_timestamp_nanoseconds;
use crate::types::{MarketData, RingKey, SpeedMode};

/// The single exclusive writer of one global SPMC shared-memory ring.
pub struct MarketDataWriter {
    ring_key: RingKey,
    spec: RingSpec,
    mapping: RawMmap,
    /// Mirrors `header.published_sequence` so publishing avoids an atomic load on the hot path.
    published_sequence: Cell<u64>,
}

impl MarketDataWriter {
    /// Opens or initializes the global ring for `ring_key` in `speed_mode`.
    ///
    /// Acquires a non-blocking exclusive `flock` so two writers can never corrupt the same ring.
    /// Pre-allocates backing pages (`posix_fallocate` + `MAP_POPULATE`) to prevent hot-path
    /// `SIGBUS` and page-fault spikes. Joins an existing ring if its layout fingerprint and speed
    /// mode match; otherwise resets the ring and increments its epoch.
    pub fn open(root_directory: &Path, ring_key: RingKey, speed_mode: SpeedMode) -> Result<Self> {
        let path = ring_key.file_path(root_directory);
        if let Some(directory) = path.parent() {
            create_dir_all(directory)
                .with_context(|| format!("failed to create {}", directory.display()))?;
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)
            .with_context(|| format!("failed to open {}", path.display()))?;
        lock_exclusive_nonblocking(&file).with_context(|| {
            format!(
                "failed to acquire exclusive writer lock on {}",
                path.display()
            )
        })?;

        let spec = RingSpec::for_type(ring_key.market_data_type);
        let expected_length = spec.file_length();
        let existing_length = file.metadata()?.len();
        let same_length = existing_length == expected_length as u64;
        if !same_length {
            file.set_len(expected_length as u64)
                .with_context(|| format!("failed to size {}", path.display()))?;
        }

        let mapping = RawMmap::map_read_write(file, expected_length)
            .with_context(|| format!("failed to map {}", path.display()))?;
        let header = mapping.header_mut_ptr();
        let reusable = same_length
            && header_matches_spec(header.cast_const(), &spec, speed_mode).is_ok()
            && unsafe { (*header).epoch.load(Ordering::Acquire) } > 0;

        let published_sequence = if reusable {
            unsafe { (*header).published_sequence.load(Ordering::Acquire) }
        } else {
            let previous_epoch = if same_length && unsafe { (*header).magic == RING_MAGIC } {
                unsafe { (*header).epoch.load(Ordering::Acquire) }
            } else {
                0
            };
            let next_epoch = previous_epoch.wrapping_add(1).max(1);
            // Clear every slot version to 0 before publishing the new epoch so a reader never
            // mistakes a stale slot version from a previous layout for a new message.
            for slot_index in 0..spec.slot_count {
                let slot_ptr = mapping.slot_ptr(&spec, slot_index);
                unsafe {
                    (*slot_ptr.cast::<AtomicU64>()).store(0, Ordering::Relaxed);
                }
            }
            unsafe {
                (*header).magic = RING_MAGIC;
                (*header).layout_fingerprint = spec.layout_fingerprint;
                (*header).slot_stride =
                    u32::try_from(spec.slot_stride).expect("slot stride fits u32");
                (*header).slot_count = u32::try_from(spec.slot_count).expect("slot count fits u32");
                (*header).market_data_type = spec.market_data_type as u8;
                (*header)
                    .speed_mode
                    .store(speed_mode as u8, Ordering::Release);
                (*header).published_sequence.store(0, Ordering::Relaxed);
                fence(Ordering::Release);
                (*header).epoch.store(next_epoch, Ordering::Release);
            }
            0
        };

        Ok(Self {
            ring_key,
            spec,
            mapping,
            published_sequence: Cell::new(published_sequence),
        })
    }

    /// Stamps `write_time_nanoseconds` and publishes `data` into the next Seqlock slot with zero
    /// heap allocations and zero `&[u8]` aliasing.
    pub fn publish(&self, data: &MarketData) {
        debug_assert_eq!(
            data.topic().ring_key(),
            self.ring_key,
            "cannot publish {} to the {} ring",
            data.topic(),
            self.ring_key
        );
        let write_time_nanoseconds = get_monotonic_timestamp_nanoseconds();
        let mut words = [0_u64; MAX_PAYLOAD_WORDS];
        let word_count = encode_market_data(data, write_time_nanoseconds, &mut words);
        debug_assert_eq!(word_count, self.spec.payload_words);

        let next_sequence = self.published_sequence.get() + 1;
        let slot_index = ((next_sequence - 1) as usize) & self.spec.slot_mask();
        let slot_ptr = self.mapping.slot_ptr(&self.spec, slot_index);
        let version_ptr = slot_ptr.cast::<AtomicU64>();
        let payload_ptr = unsafe { slot_ptr.add(SLOT_VERSION_BYTES).cast::<AtomicU64>() };

        let odd_version = next_sequence * 2 - 1;
        let even_version = next_sequence * 2;

        // 1. Mark slot as write-in-progress (odd version).
        unsafe { (*version_ptr).store(odd_version, Ordering::Release) };
        fence(Ordering::Release);

        // 2. Write payload words using relaxed atomics (eliminating data-race UB on overrun).
        for (index, word) in words.iter().take(word_count).enumerate() {
            unsafe {
                (*payload_ptr.add(index)).store(*word, Ordering::Relaxed);
            }
        }

        // 3. Commit slot (even version) and update global published sequence for joining readers.
        unsafe {
            (*version_ptr).store(even_version, Ordering::Release);
            (*self.mapping.header_ptr())
                .published_sequence
                .store(next_sequence, Ordering::Release);
        }
        self.published_sequence.set(next_sequence);
    }
}

#[cfg(test)]
mod tests {
    use std::fs::rename;
    use std::hint::spin_loop;
    use std::num::NonZeroU64;
    use std::slice;
    use std::sync::{Arc, Barrier};
    use std::thread::{self, JoinHandle};

    use tempfile::{TempDir, tempdir};

    use super::*;
    use crate::shared_memory::MarketDataReader;
    use crate::testing::{
        test_bbo, test_instrument, test_kline, test_order_book, test_price, test_subscription,
        test_topic, test_trade,
    };
    use crate::types::{
        Currency, Exchange, FixedDecimal, Instrument, LatencyMetric, MarketDataType, Subscription,
        Topic, UnderlyingType,
    };

    const MESSAGE_COUNT: u64 = 10_000;
    const SENTINEL_SEQUENCE: u64 = u64::MAX;
    const MAX_READER_POLLS: usize = 1_000_000;

    #[derive(Default)]
    struct Collector {
        bbo_sequences: Vec<u64>,
        trade_sequences: Vec<u64>,
        aggregate_trade_sequences: Vec<u64>,
        order_book_sequences: Vec<u64>,
        mark_prices: Vec<FixedDecimal>,
        index_prices: Vec<FixedDecimal>,
        kline_open_times: Vec<NonZeroU64>,
    }

    impl Collector {
        fn collect(&mut self, data: &MarketData, _received_at_nanoseconds: NonZeroU64) {
            match data {
                MarketData::Bbo(bbo) => self.bbo_sequences.push(bbo.sequence),
                MarketData::Trade(trade) => self.trade_sequences.push(trade.sequence),
                MarketData::AggregateTrade(trade) => {
                    self.aggregate_trade_sequences.push(trade.sequence)
                }
                MarketData::OrderBook(order_book) => {
                    self.order_book_sequences.push(order_book.sequence)
                }
                MarketData::MarkPrice(price) => self.mark_prices.push(price.price),
                MarketData::IndexPrice(price) => self.index_prices.push(price.price),
                MarketData::Kline(kline) => self.kline_open_times.push(kline.open_time_nanoseconds),
            }
        }
    }

    fn instrument() -> Instrument {
        test_instrument(
            Exchange::Binance,
            Currency::Btc,
            Currency::Usdt,
            UnderlyingType::Spot,
        )
    }

    fn ether_instrument() -> Instrument {
        test_instrument(
            Exchange::Binance,
            Currency::Eth,
            Currency::Usdt,
            UnderlyingType::Spot,
        )
    }

    fn topic(market_data_type: MarketDataType) -> Topic {
        test_topic(instrument(), market_data_type)
    }

    fn subscription(directory: &TempDir, market_data_type: MarketDataType) -> Subscription {
        test_subscription(directory.path(), topic(market_data_type))
    }

    fn writer(directory: &TempDir, market_data_type: MarketDataType) -> MarketDataWriter {
        MarketDataWriter::open(
            directory.path(),
            topic(market_data_type).ring_key(),
            SpeedMode::LowSpeed,
        )
        .expect("writer open is expected to not fail")
    }

    fn market_data_reader(subscriptions: &[Subscription]) -> MarketDataReader {
        MarketDataReader::open(subscriptions, SpeedMode::LowSpeed)
            .expect("market_data_reader open is expected to not fail")
    }

    fn bbo(sequence: u64) -> MarketData {
        MarketData::Bbo(test_bbo(instrument(), sequence))
    }

    fn ether_bbo(sequence: u64) -> MarketData {
        MarketData::Bbo(test_bbo(ether_instrument(), sequence))
    }

    fn trade(sequence: u64) -> MarketData {
        MarketData::Trade(test_trade(instrument(), sequence))
    }

    fn aggregate_trade(sequence: u64) -> MarketData {
        MarketData::AggregateTrade(test_trade(instrument(), sequence))
    }

    fn order_book(sequence: u64) -> MarketData {
        MarketData::OrderBook(test_order_book(instrument(), sequence))
    }

    fn mark_price() -> MarketData {
        MarketData::MarkPrice(test_price(instrument()))
    }

    fn index_price() -> MarketData {
        MarketData::IndexPrice(test_price(instrument()))
    }

    fn kline(open_time_nanoseconds: u64) -> MarketData {
        MarketData::Kline(test_kline(
            instrument(),
            NonZeroU64::new(open_time_nanoseconds).expect("a bar opens after the epoch"),
        ))
    }

    fn poll(market_data_reader: &MarketDataReader, collector: &mut Collector) -> usize {
        market_data_reader
            .poll(|data, received_at_nanoseconds| collector.collect(data, received_at_nanoseconds))
            .expect("poll is expected to not fail")
            .handled
    }

    fn read_bbo_until_sentinel(
        subscription: Subscription,
        ready: Arc<Barrier>,
    ) -> JoinHandle<Vec<u64>> {
        thread::spawn(move || {
            let market_data_reader =
                MarketDataReader::open(slice::from_ref(&subscription), SpeedMode::LowSpeed)
                    .expect("the test reader must open the ring its writer created");
            ready.wait();

            let mut sequences = Vec::new();
            let mut saw_sentinel = false;
            for _ in 0..MAX_READER_POLLS {
                market_data_reader
                    .poll(|data, _received_at_nanoseconds| {
                        if let MarketData::Bbo(bbo) = data {
                            sequences.push(bbo.sequence);
                            saw_sentinel |= bbo.sequence == SENTINEL_SEQUENCE;
                        }
                    })
                    .expect("the concurrent test reader must not see a decode error");
                if saw_sentinel {
                    break;
                }
                spin_loop();
            }
            assert!(
                saw_sentinel,
                "the concurrent reader must observe its sentinel message"
            );
            sequences
        })
    }

    #[test]
    fn concurrent_readers_observe_their_instruments_monotonically() {
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let bitcoin_subscription = subscription(&directory, MarketDataType::Bbo);
        let ether_subscription = test_subscription(
            directory.path(),
            test_topic(ether_instrument(), MarketDataType::Bbo),
        );
        let writer = writer(&directory, MarketDataType::Bbo);
        let ready = Arc::new(Barrier::new(3));
        let bitcoin_reader = read_bbo_until_sentinel(bitcoin_subscription, Arc::clone(&ready));
        let ether_reader = read_bbo_until_sentinel(ether_subscription, Arc::clone(&ready));

        ready.wait();
        for sequence in 0..MESSAGE_COUNT {
            let data = if sequence % 2 == 0 {
                bbo(sequence)
            } else {
                ether_bbo(sequence)
            };
            writer.publish(&data);
        }
        writer.publish(&bbo(SENTINEL_SEQUENCE));
        writer.publish(&ether_bbo(SENTINEL_SEQUENCE));

        let bitcoin_sequences = bitcoin_reader
            .join()
            .expect("the bitcoin reader thread must finish without panicking");
        let ether_sequences = ether_reader
            .join()
            .expect("the ether reader thread must finish without panicking");
        let expected_count =
            usize::try_from(MESSAGE_COUNT / 2).expect("the test message count fits in usize") + 1;
        assert_eq!(expected_count, bitcoin_sequences.len());
        assert_eq!(expected_count, ether_sequences.len());
        for sequences in [bitcoin_sequences, ether_sequences] {
            assert!(sequences.windows(2).all(|window| window[0] < window[1]));
            assert_eq!(sequences.last().copied(), Some(SENTINEL_SEQUENCE));
        }
    }

    #[test]
    fn reader_dispatches_every_topic() {
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let bbo_writer = writer(&directory, MarketDataType::Bbo);
        let trade_writer = writer(&directory, MarketDataType::Trade);
        let aggregate_trade_writer = writer(&directory, MarketDataType::AggregateTrade);
        let order_book_writer = writer(&directory, MarketDataType::OrderBook);
        let market_data_reader = market_data_reader(&[
            subscription(&directory, MarketDataType::Bbo),
            subscription(&directory, MarketDataType::Trade),
            subscription(&directory, MarketDataType::AggregateTrade),
            subscription(&directory, MarketDataType::OrderBook),
        ]);
        let mut collector = Collector::default();

        assert_eq!(0, poll(&market_data_reader, &mut collector));
        bbo_writer.publish(&bbo(7));
        bbo_writer.publish(&bbo(8));
        trade_writer.publish(&trade(9));
        aggregate_trade_writer.publish(&aggregate_trade(10));
        order_book_writer.publish(&order_book(11));

        assert_eq!(5, poll(&market_data_reader, &mut collector));
        assert_eq!(vec![7, 8], collector.bbo_sequences);
        assert_eq!(vec![9], collector.trade_sequences);
        assert_eq!(vec![10], collector.aggregate_trade_sequences);
        assert_eq!(vec![11], collector.order_book_sequences);
    }

    #[test]
    fn sequences_above_u32_survive_the_ring() {
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let bbo_writer = writer(&directory, MarketDataType::Bbo);
        let trade_writer = writer(&directory, MarketDataType::Trade);
        let order_book_writer = writer(&directory, MarketDataType::OrderBook);
        let market_data_reader = market_data_reader(&[
            subscription(&directory, MarketDataType::Bbo),
            subscription(&directory, MarketDataType::Trade),
            subscription(&directory, MarketDataType::OrderBook),
        ]);
        let mut collector = Collector::default();
        let above_u32 = u64::from(u32::MAX) + 1;

        bbo_writer.publish(&bbo(above_u32));
        trade_writer.publish(&trade(above_u32 + 1));
        order_book_writer.publish(&order_book(above_u32 + 2));

        assert_eq!(3, poll(&market_data_reader, &mut collector));
        assert_eq!(vec![above_u32], collector.bbo_sequences);
        assert_eq!(vec![above_u32 + 1], collector.trade_sequences);
        assert_eq!(vec![above_u32 + 2], collector.order_book_sequences);
    }

    #[test]
    fn reader_dispatches_mark_and_index_price_and_kline() {
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let mark_price_writer = writer(&directory, MarketDataType::MarkPrice);
        let index_price_writer = writer(&directory, MarketDataType::IndexPrice);
        let kline_writer = writer(&directory, MarketDataType::Kline);
        let market_data_reader = market_data_reader(&[
            subscription(&directory, MarketDataType::MarkPrice),
            subscription(&directory, MarketDataType::IndexPrice),
            subscription(&directory, MarketDataType::Kline),
        ]);
        let mut collector = Collector::default();

        mark_price_writer.publish(&mark_price());
        index_price_writer.publish(&index_price());
        kline_writer.publish(&kline(2_000));

        assert_eq!(3, poll(&market_data_reader, &mut collector));
        let expected_price: FixedDecimal = "101.5".parse().expect("valid");
        assert_eq!(vec![expected_price], collector.mark_prices);
        assert_eq!(vec![expected_price], collector.index_prices);
        assert_eq!(
            vec![NonZeroU64::new(2_000).expect("not zero")],
            collector.kline_open_times
        );
    }

    #[test]
    fn global_spmc_ring_filters_per_reader_without_duplicating_writes() {
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let bitcoin_subscription = subscription(&directory, MarketDataType::Bbo);
        let ether_subscription = test_subscription(
            directory.path(),
            test_topic(ether_instrument(), MarketDataType::Bbo),
        );
        assert_eq!(bitcoin_subscription.path, ether_subscription.path);

        let writer = writer(&directory, MarketDataType::Bbo);
        let btc_only_reader = market_data_reader(slice::from_ref(&bitcoin_subscription));
        let both_reader = market_data_reader(&[bitcoin_subscription, ether_subscription]);

        writer.publish(&bbo(1));
        writer.publish(&ether_bbo(2));

        let mut btc_collector = Collector::default();
        let mut both_collector = Collector::default();
        assert_eq!(1, poll(&btc_only_reader, &mut btc_collector));
        assert_eq!(2, poll(&both_reader, &mut both_collector));
        assert_eq!(vec![1], btc_collector.bbo_sequences);
        assert_eq!(vec![1, 2], both_collector.bbo_sequences);
    }

    #[test]
    fn writer_stamps_write_time_and_keeps_receive_time() {
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let subscription = subscription(&directory, MarketDataType::Trade);
        let writer = writer(&directory, MarketDataType::Trade);
        let market_data_reader = market_data_reader(slice::from_ref(&subscription));
        let MarketData::Trade(mut sent) = trade(1) else {
            panic!("trade() is expected to build a trade");
        };
        sent.latency_metric = LatencyMetric::new(NonZeroU64::MIN);
        writer.publish(&MarketData::Trade(sent));

        let mut received = Vec::new();
        market_data_reader
            .poll(|data, _received_at_nanoseconds| {
                if let MarketData::Trade(trade) = data {
                    received.push(trade.latency_metric);
                }
            })
            .expect("poll is expected to not fail");
        assert_eq!(1, received.len());
        assert_eq!(NonZeroU64::MIN, received[0].kernel_receive_time_nanoseconds);
        assert!(received[0].write_time_nanoseconds > NonZeroU64::MIN);
    }

    #[test]
    fn exclusive_flock_refuses_a_second_writer_on_the_same_ring() {
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let _first_writer = writer(&directory, MarketDataType::Bbo);
        let second_result = MarketDataWriter::open(
            directory.path(),
            topic(MarketDataType::Bbo).ring_key(),
            SpeedMode::LowSpeed,
        );
        assert!(second_result.is_err());
    }

    #[test]
    fn running_reader_survives_writer_restart() {
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let subscription = subscription(&directory, MarketDataType::Bbo);
        let first_writer = writer(&directory, MarketDataType::Bbo);
        let market_data_reader = market_data_reader(slice::from_ref(&subscription));
        let mut collector = Collector::default();

        first_writer.publish(&bbo(1));
        poll(&market_data_reader, &mut collector);
        drop(first_writer);

        let second_writer = writer(&directory, MarketDataType::Bbo);
        second_writer.publish(&bbo(2));
        poll(&market_data_reader, &mut collector);

        assert_eq!(vec![1, 2], collector.bbo_sequences);
    }

    #[test]
    fn late_reader_starts_from_current_position() {
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let subscription = subscription(&directory, MarketDataType::Bbo);
        let writer = writer(&directory, MarketDataType::Bbo);
        writer.publish(&bbo(1));

        let market_data_reader = market_data_reader(slice::from_ref(&subscription));
        let mut collector = Collector::default();
        assert_eq!(0, poll(&market_data_reader, &mut collector));

        writer.publish(&bbo(2));
        poll(&market_data_reader, &mut collector);
        assert_eq!(vec![2], collector.bbo_sequences);
    }

    #[test]
    fn overrun_reader_recovers_to_latest() {
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let subscription = subscription(&directory, MarketDataType::Bbo);
        let writer = writer(&directory, MarketDataType::Bbo);
        let market_data_reader = market_data_reader(slice::from_ref(&subscription));
        let mut collector = Collector::default();

        let lapping_count = (RingSpec::for_type(MarketDataType::Bbo).slot_count as u64) + 10;
        for sequence in 0..lapping_count {
            writer.publish(&bbo(sequence));
        }
        assert_eq!(0, poll(&market_data_reader, &mut collector));

        writer.publish(&bbo(lapping_count));
        poll(&market_data_reader, &mut collector);
        assert_eq!(vec![lapping_count], collector.bbo_sequences);
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "cannot publish")]
    fn writer_rejects_data_of_another_type_in_debug() {
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        writer(&directory, MarketDataType::Bbo).publish(&trade(1));
    }

    #[test]
    fn reader_rejects_ring_of_another_type() {
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let bbo_subscription = subscription(&directory, MarketDataType::Bbo);
        let _writer = writer(&directory, MarketDataType::Bbo);
        let mismatched = Subscription {
            topic: topic(MarketDataType::Trade),
            path: bbo_subscription.path,
        };
        assert!(MarketDataReader::open(&[mismatched], SpeedMode::LowSpeed).is_err());
    }

    #[test]
    fn reader_rejects_ring_of_another_speed_mode() {
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let bbo_subscription = subscription(&directory, MarketDataType::Bbo);
        let _writer = MarketDataWriter::open(
            directory.path(),
            topic(MarketDataType::Bbo).ring_key(),
            SpeedMode::HighSpeed,
        )
        .expect("writer open is expected to not fail");
        let error = MarketDataReader::open(&[bbo_subscription], SpeedMode::LowSpeed)
            .err()
            .expect("mismatched speed mode must be refused");
        assert!(format!("{error:#}").contains("high_speed"), "{error:#}");
    }

    #[test]
    fn running_reader_fails_when_writer_restarts_in_another_speed_mode() {
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let bbo_subscription = subscription(&directory, MarketDataType::Bbo);
        let first_writer = MarketDataWriter::open(
            directory.path(),
            topic(MarketDataType::Bbo).ring_key(),
            SpeedMode::LowSpeed,
        )
        .expect("writer open is expected to not fail");
        let market_data_reader =
            MarketDataReader::open(slice::from_ref(&bbo_subscription), SpeedMode::LowSpeed)
                .expect("reader open is expected to not fail");
        first_writer.publish(&bbo(1));
        let mut collector = Collector::default();
        assert_eq!(1, poll(&market_data_reader, &mut collector));
        drop(first_writer);

        let _second_writer = MarketDataWriter::open(
            directory.path(),
            topic(MarketDataType::Bbo).ring_key(),
            SpeedMode::HighSpeed,
        )
        .expect("writer reopens in high_speed mode");
        let error = market_data_reader
            .poll(|data, received_at_nanoseconds| collector.collect(data, received_at_nanoseconds))
            .expect_err("speed mode change must be caught on epoch change");
        assert!(format!("{error:#}").contains("high_speed"), "{error:#}");
    }

    #[test]
    fn poll_reports_has_more_until_subscribed_and_filtered_slots_are_drained() {
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let bitcoin_subscription = subscription(&directory, MarketDataType::Bbo);
        let bbo_writer = writer(&directory, MarketDataType::Bbo);
        let reader = market_data_reader(slice::from_ref(&bitcoin_subscription));
        let mut collector = Collector::default();

        // More than MAX_SLOTS_SCANNED_PER_RING_POLL (256) unsubscribed messages followed by one
        // subscribed message must report `has_more = true` even when `handled == 0`.
        for sequence in 0..300 {
            bbo_writer.publish(&ether_bbo(sequence));
        }
        bbo_writer.publish(&bbo(999));

        let first = reader
            .poll(|data, received_at_nanoseconds| collector.collect(data, received_at_nanoseconds))
            .expect("poll succeeds");
        assert_eq!(0, first.handled);
        assert!(first.has_more);

        let second = reader
            .poll(|data, received_at_nanoseconds| collector.collect(data, received_at_nanoseconds))
            .expect("poll succeeds");
        assert_eq!(1, second.handled);
        assert!(!second.has_more);
        assert_eq!(vec![999], collector.bbo_sequences);

        // More than MAX_MESSAGES_PER_RING_POLL (64) subscribed messages also set `has_more = true`.
        for sequence in 1_000..1_070 {
            bbo_writer.publish(&bbo(sequence));
        }
        let batch = reader
            .poll(|data, received_at_nanoseconds| collector.collect(data, received_at_nanoseconds))
            .expect("poll succeeds");
        assert_eq!(64, batch.handled);
        assert!(batch.has_more);

        let remainder = reader
            .poll(|data, received_at_nanoseconds| collector.collect(data, received_at_nanoseconds))
            .expect("poll succeeds");
        assert_eq!(6, remainder.handled);
        assert!(!remainder.has_more);
    }

    #[test]
    fn writer_resets_ring_written_with_another_type() {
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        drop(writer(&directory, MarketDataType::Bbo));
        let trade_subscription = subscription(&directory, MarketDataType::Trade);
        rename(
            subscription(&directory, MarketDataType::Bbo).path,
            &trade_subscription.path,
        )
        .expect("renaming the bbo ring is expected to not fail");

        let trade_writer = writer(&directory, MarketDataType::Trade);
        let market_data_reader = market_data_reader(slice::from_ref(&trade_subscription));
        let mut collector = Collector::default();
        trade_writer.publish(&trade(3));
        poll(&market_data_reader, &mut collector);
        assert_eq!(vec![3], collector.trade_sequences);
    }
}
