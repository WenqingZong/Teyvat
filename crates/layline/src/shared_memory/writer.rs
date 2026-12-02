use std::fs::{OpenOptions, create_dir_all};
use std::path::Path;

use anyhow::{Context, Result};
use bcast::{RingBuffer, Writer};
use memmap2::{MmapMut, MmapOptions};
use rkyv::rancor::Error as RkyvError;
use rkyv::util::AlignedVec;

use super::ring_format::{METADATA_RANGE, RING_FILE_LENGTH, read_market_data_type, write_metadata};
use crate::time::get_current_timestamp_nanoseconds;
use crate::types::{MarketData, RingKey, StrategyName, Topic};

/// A message serialized once, then written into the ring of every strategy that reads its topic.
pub struct SerializedMarketData {
    topic: Topic,
    bytes: AlignedVec,
}

impl SerializedMarketData {
    /// Stamps the provider write time first, so serialization and every ring copy count as transport.
    /// Panics if serialization fails: a `Bbo`, `Trade` or `OrderBook` always fits, so a failure is a bug.
    pub fn new(data: &MarketData) -> Self {
        let provider_write_time_nanoseconds = get_current_timestamp_nanoseconds();
        let bytes = match *data {
            MarketData::Bbo(mut bbo) => {
                bbo.latency_metric.provider_write_time_nanoseconds =
                    provider_write_time_nanoseconds;
                rkyv::to_bytes::<RkyvError>(&bbo).expect("a Bbo always serializes")
            }
            MarketData::Trade(mut trade) | MarketData::AggregateTrade(mut trade) => {
                trade.latency_metric.provider_write_time_nanoseconds =
                    provider_write_time_nanoseconds;
                rkyv::to_bytes::<RkyvError>(&trade).expect("a Trade always serializes")
            }
            MarketData::OrderBook(mut order_book) => {
                order_book.latency_metric.provider_write_time_nanoseconds =
                    provider_write_time_nanoseconds;
                rkyv::to_bytes::<RkyvError>(&order_book).expect("an OrderBook always serializes")
            }
            MarketData::MarkPrice(mut price) | MarketData::IndexPrice(mut price) => {
                price.latency_metric.provider_write_time_nanoseconds =
                    provider_write_time_nanoseconds;
                rkyv::to_bytes::<RkyvError>(&price).expect("a Price always serializes")
            }
            MarketData::Kline(mut kline) => {
                kline.latency_metric.provider_write_time_nanoseconds =
                    provider_write_time_nanoseconds;
                rkyv::to_bytes::<RkyvError>(&kline).expect("a Kline always serializes")
            }
        };
        Self {
            topic: data.topic(),
            bytes,
        }
    }

    pub fn topic(&self) -> Topic {
        self.topic
    }
}

/// The single writer of one strategy's ring.
pub struct MarketDataWriter {
    ring_key: RingKey,
    writer: Writer,
    // AI TODO: now this memory map is read, so this comment is wrong, and field name should not start with _ now.
    // Never read, only kept alive: `writer` points into this mapping, and dropping it would unmap the
    // ring under the writer. Declared after `writer`, so it is dropped after it.
    _memory_map: MmapMut,
}

impl MarketDataWriter {
    /// Joins an existing ring of the same format so a running strategy sees a continuous stream; otherwise resets it.
    pub fn open(
        root_directory: &Path,
        strategy_name: &StrategyName,
        ring_key: RingKey,
    ) -> Result<Self> {
        let path = ring_key.file_path(root_directory, strategy_name);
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
        let resized = file.metadata()?.len() != RING_FILE_LENGTH;
        if resized {
            file.set_len(RING_FILE_LENGTH)?;
        }

        let memory_map = unsafe { MmapOptions::new().map_mut(&file)? };
        let market_data_type = ring_key.market_data_type;
        // A new, resized or foreign file is reset; only a ring of this format and type is joined.
        let reusable = !resized
            && read_market_data_type(&memory_map[METADATA_RANGE]).is_ok_and(
                |existing_market_data_type| existing_market_data_type == market_data_type,
            );
        let ring = RingBuffer::new(memory_map.as_ref());
        let writer = if reusable {
            ring.join_writer()
        } else {
            ring.into_writer_with_metadata(|metadata| write_metadata(metadata, market_data_type))
        };
        Ok(Self {
            ring_key,
            writer,
            _memory_map: memory_map,
        })
    }

    /// Rewrites the ring from position 0, so a reader that starts at 0 sees the history a fresh
    /// subscription writes next instead of an earlier producer position.
    pub fn reset(&mut self) {
        let market_data_type = self.ring_key.market_data_type;
        self.writer = RingBuffer::new(self._memory_map.as_ref())
            .into_writer_with_metadata(|metadata| write_metadata(metadata, market_data_type));
    }

    pub fn publish(&self, serialized: &SerializedMarketData) {
        debug_assert_eq!(
            serialized.topic.ring_key(),
            self.ring_key,
            "cannot publish {} to the {} ring",
            serialized.topic,
            self.ring_key
        );
        let mut claim = self.writer.claim(serialized.bytes.len(), true);
        claim.get_buffer_mut().copy_from_slice(&serialized.bytes);
        claim.commit();
    }
}

#[cfg(test)]
mod tests {
    use std::fs::rename;
    use std::num::NonZeroU64;
    use std::slice;

    use rust_decimal::{Decimal, dec};
    use tempfile::{TempDir, tempdir};

    use super::*;
    use crate::shared_memory::MAX_PAYLOAD_LENGTH;
    use crate::shared_memory::MarketDataReader;
    use crate::shared_memory::ring_format::RING_CAPACITY;
    use crate::testing::{
        test_bbo, test_instrument, test_kline, test_order_book, test_price, test_subscription,
        test_topic, test_trade,
    };
    use crate::types::Subscription;
    use crate::types::{
        Bbo, Currency, Exchange, Instrument, LatencyMetric, MarketDataType, UnderlyingType,
    };

    const STRATEGY_NAME: &str = "test_strategy";
    const OTHER_STRATEGY_NAME: &str = "other_strategy";

    #[derive(Default)]
    struct Collector {
        bbo_sequences: Vec<u64>,
        trade_sequences: Vec<u64>,
        aggregate_trade_sequences: Vec<u64>,
        order_book_sequences: Vec<u64>,
        mark_prices: Vec<Decimal>,
        index_prices: Vec<Decimal>,
        kline_open_times: Vec<NonZeroU64>,
    }

    impl Collector {
        fn collect(&mut self, data: MarketData, _received_at_nanoseconds: NonZeroU64) {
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

    fn topic(market_data_type: MarketDataType) -> Topic {
        test_topic(instrument(), market_data_type)
    }

    fn subscription(directory: &TempDir, market_data_type: MarketDataType) -> Subscription {
        let strategy_name = StrategyName::from(STRATEGY_NAME);
        test_subscription(directory.path(), &strategy_name, topic(market_data_type))
    }

    fn writer(directory: &TempDir, market_data_type: MarketDataType) -> MarketDataWriter {
        let strategy_name = StrategyName::from(STRATEGY_NAME);
        MarketDataWriter::open(
            directory.path(),
            &strategy_name,
            topic(market_data_type).ring_key(),
        )
        .expect("writer open is expected to not fail")
    }

    fn market_data_reader(subscriptions: &[Subscription]) -> MarketDataReader {
        MarketDataReader::open(subscriptions)
            .expect("market_data_reader open is expected to not fail")
    }

    fn bbo(sequence: u64) -> MarketData {
        MarketData::Bbo(test_bbo(instrument(), sequence))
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

    fn ether_instrument() -> Instrument {
        test_instrument(
            Exchange::Binance,
            Currency::Eth,
            Currency::Usdt,
            UnderlyingType::Spot,
        )
    }

    fn ether_bbo(sequence: u64) -> MarketData {
        MarketData::Bbo(test_bbo(ether_instrument(), sequence))
    }

    fn publish(writer: &MarketDataWriter, data: MarketData) {
        writer.publish(&serialized(&data));
    }

    fn serialized(data: &MarketData) -> SerializedMarketData {
        SerializedMarketData::new(data)
    }

    fn poll(market_data_reader: &MarketDataReader, collector: &mut Collector) -> usize {
        market_data_reader
            .poll(|data, received_at_nanoseconds| collector.collect(data, received_at_nanoseconds))
            .expect("poll is expected to not fail")
    }

    #[test]
    fn reader_dispatches_every_topic() {
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let bbo_subscription = subscription(&directory, MarketDataType::Bbo);
        let trade_subscription = subscription(&directory, MarketDataType::Trade);
        let aggregate_trade_subscription = subscription(&directory, MarketDataType::AggregateTrade);
        let order_book_subscription = subscription(&directory, MarketDataType::OrderBook);
        let bbo_writer = writer(&directory, MarketDataType::Bbo);
        let trade_writer = writer(&directory, MarketDataType::Trade);
        let aggregate_trade_writer = writer(&directory, MarketDataType::AggregateTrade);
        let order_book_writer = writer(&directory, MarketDataType::OrderBook);
        let market_data_reader = market_data_reader(&[
            bbo_subscription,
            trade_subscription,
            aggregate_trade_subscription,
            order_book_subscription,
        ]);
        let mut collector = Collector::default();

        assert_eq!(0, poll(&market_data_reader, &mut collector));
        publish(&bbo_writer, bbo(7));
        publish(&bbo_writer, bbo(8));
        publish(&trade_writer, trade(9));
        publish(&aggregate_trade_writer, aggregate_trade(10));
        publish(&order_book_writer, order_book(11));

        assert_eq!(5, poll(&market_data_reader, &mut collector));
        assert_eq!(vec![7, 8], collector.bbo_sequences);
        assert_eq!(vec![9], collector.trade_sequences);
        assert_eq!(vec![10], collector.aggregate_trade_sequences);
        assert_eq!(vec![11], collector.order_book_sequences);
    }

    /// Binance's futures ids passed 2^32; the ring must carry them whole. `usize` does not: rkyv
    /// archives it as a 32-bit integer without the `pointer_width_64` feature, which truncated
    /// every sequence to its low 32 bits.
    #[test]
    fn sequences_above_u32_survive_the_ring() {
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let bbo_subscription = subscription(&directory, MarketDataType::Bbo);
        let trade_subscription = subscription(&directory, MarketDataType::Trade);
        let order_book_subscription = subscription(&directory, MarketDataType::OrderBook);
        let bbo_writer = writer(&directory, MarketDataType::Bbo);
        let trade_writer = writer(&directory, MarketDataType::Trade);
        let order_book_writer = writer(&directory, MarketDataType::OrderBook);
        let market_data_reader = market_data_reader(&[
            bbo_subscription,
            trade_subscription,
            order_book_subscription,
        ]);
        let mut collector = Collector::default();
        let above_u32 = u64::from(u32::MAX) + 1;

        publish(&bbo_writer, bbo(above_u32));
        publish(&trade_writer, trade(above_u32 + 1));
        publish(&order_book_writer, order_book(above_u32 + 2));

        assert_eq!(3, poll(&market_data_reader, &mut collector));
        assert_eq!(vec![above_u32], collector.bbo_sequences);
        assert_eq!(vec![above_u32 + 1], collector.trade_sequences);
        assert_eq!(vec![above_u32 + 2], collector.order_book_sequences);
    }

    #[test]
    fn reader_dispatches_mark_and_index_price() {
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let mark_price_subscription = subscription(&directory, MarketDataType::MarkPrice);
        let index_price_subscription = subscription(&directory, MarketDataType::IndexPrice);
        let mark_price_writer = writer(&directory, MarketDataType::MarkPrice);
        let index_price_writer = writer(&directory, MarketDataType::IndexPrice);
        let market_data_reader =
            market_data_reader(&[mark_price_subscription, index_price_subscription]);
        let mut collector = Collector::default();

        publish(&mark_price_writer, mark_price());
        publish(&index_price_writer, index_price());

        assert_eq!(2, poll(&market_data_reader, &mut collector));
        assert_eq!(vec![dec!(101.5)], collector.mark_prices);
        assert_eq!(vec![dec!(101.5)], collector.index_prices);
    }

    #[test]
    fn kline_reader_starts_at_zero_and_reset_hides_the_previous_bars() {
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let kline_subscription = subscription(&directory, MarketDataType::Kline);
        let mut kline_writer = writer(&directory, MarketDataType::Kline);
        let reader = market_data_reader(&[kline_subscription]);
        let mut collector = Collector::default();

        publish(&kline_writer, kline(1_000));
        assert_eq!(1, poll(&reader, &mut collector));
        assert_eq!(
            vec![NonZeroU64::new(1_000).expect("not zero")],
            collector.kline_open_times
        );

        // A new subscription resets the ring before writing its history; a reader opened afterwards
        // must see only that history, never what the previous producer position held.
        kline_writer.reset();
        publish(&kline_writer, kline(2_000));
        let restarted_reader =
            market_data_reader(&[subscription(&directory, MarketDataType::Kline)]);
        let mut restarted_collector = Collector::default();
        assert_eq!(1, poll(&restarted_reader, &mut restarted_collector));
        assert_eq!(
            vec![NonZeroU64::new(2_000).expect("not zero")],
            restarted_collector.kline_open_times
        );
    }

    #[test]
    fn instruments_sharing_a_ring_are_each_read_once() {
        let strategy_name = StrategyName::from(STRATEGY_NAME);
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let bitcoin_subscription = subscription(&directory, MarketDataType::Bbo);
        let ether_subscription = test_subscription(
            directory.path(),
            &strategy_name,
            test_topic(ether_instrument(), MarketDataType::Bbo),
        );
        assert_eq!(bitcoin_subscription.path, ether_subscription.path);
        let writer = writer(&directory, MarketDataType::Bbo);
        let market_data_reader = market_data_reader(&[bitcoin_subscription, ether_subscription]);
        let mut collector = Collector::default();

        publish(&writer, bbo(1));
        publish(&writer, ether_bbo(2));

        assert_eq!(2, poll(&market_data_reader, &mut collector));
        assert_eq!(vec![1, 2], collector.bbo_sequences);
    }

    #[test]
    fn one_serialization_reaches_every_strategy_ring() {
        let other_strategy_name = StrategyName::from(OTHER_STRATEGY_NAME);
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let ring_key = topic(MarketDataType::Bbo).ring_key();
        let other_writer = MarketDataWriter::open(directory.path(), &other_strategy_name, ring_key)
            .expect("writer open is expected to not fail");
        let writer = writer(&directory, MarketDataType::Bbo);
        let other_subscription = test_subscription(
            directory.path(),
            &other_strategy_name,
            topic(MarketDataType::Bbo),
        );
        let reader = market_data_reader(&[subscription(&directory, MarketDataType::Bbo)]);
        let other_reader = market_data_reader(&[other_subscription]);

        let serialized = serialized(&bbo(5));
        writer.publish(&serialized);
        other_writer.publish(&serialized);

        for reader in [&reader, &other_reader] {
            let mut collector = Collector::default();
            poll(reader, &mut collector);
            assert_eq!(vec![5], collector.bbo_sequences);
        }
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
        sent.latency_metric = LatencyMetric::received(NonZeroU64::MIN);
        publish(&writer, MarketData::Trade(sent));

        let mut received = Vec::new();
        market_data_reader
            .poll(|data, _received_at_nanoseconds| {
                if let MarketData::Trade(trade) = data {
                    received.push(trade.latency_metric);
                }
            })
            .expect("poll is expected to not fail");
        assert_eq!(1, received.len());
        assert_eq!(
            NonZeroU64::MIN,
            received[0].provider_receive_time_nanoseconds
        );
        assert!(received[0].provider_write_time_nanoseconds > NonZeroU64::MIN);
    }

    #[test]
    fn an_order_book_fits_the_payload_buffer() {
        let serialized = serialized(&order_book(1));
        assert!(
            serialized.bytes.len() <= MAX_PAYLOAD_LENGTH,
            "an order book serializes to {} bytes",
            serialized.bytes.len()
        );
    }

    #[test]
    fn running_reader_survives_writer_restart() {
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let subscription = subscription(&directory, MarketDataType::Bbo);
        let first_writer = writer(&directory, MarketDataType::Bbo);
        let market_data_reader = market_data_reader(slice::from_ref(&subscription));
        let mut collector = Collector::default();

        publish(&first_writer, bbo(1));
        poll(&market_data_reader, &mut collector);
        drop(first_writer);

        let second_writer = writer(&directory, MarketDataType::Bbo);
        publish(&second_writer, bbo(2));
        poll(&market_data_reader, &mut collector);

        assert_eq!(vec![1, 2], collector.bbo_sequences);
    }

    #[test]
    fn late_reader_starts_from_current_position() {
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let subscription = subscription(&directory, MarketDataType::Bbo);
        let writer = writer(&directory, MarketDataType::Bbo);
        publish(&writer, bbo(1));

        let market_data_reader = market_data_reader(slice::from_ref(&subscription));
        let mut collector = Collector::default();
        publish(&writer, bbo(2));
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

        let lapping_count = u64::try_from(RING_CAPACITY / size_of::<Bbo>() * 2)
            .expect("a ring's frame count fits u64");
        for sequence in 0..lapping_count {
            publish(&writer, bbo(sequence));
        }
        assert_eq!(0, poll(&market_data_reader, &mut collector));

        publish(&writer, bbo(lapping_count));
        poll(&market_data_reader, &mut collector);
        assert_eq!(vec![lapping_count], collector.bbo_sequences);
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "cannot publish")]
    fn writer_rejects_data_of_another_type_in_debug() {
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        writer(&directory, MarketDataType::Bbo).publish(&serialized(&trade(1)));
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "cannot publish")]
    fn writer_rejects_data_of_another_exchange_in_debug() {
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let okx_instrument = test_instrument(
            Exchange::Okx,
            Currency::Btc,
            Currency::Usdt,
            UnderlyingType::Spot,
        );
        writer(&directory, MarketDataType::Bbo)
            .publish(&serialized(&MarketData::Bbo(test_bbo(okx_instrument, 1))));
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
        assert!(MarketDataReader::open(&[mismatched]).is_err());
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
        publish(&trade_writer, trade(3));
        poll(&market_data_reader, &mut collector);
        assert_eq!(vec![3], collector.trade_sequences);
    }
}
