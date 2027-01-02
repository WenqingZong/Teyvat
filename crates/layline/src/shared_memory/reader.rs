use std::cell::Cell;
use std::collections::{HashMap, HashSet};
use std::fs::OpenOptions;
use std::num::NonZeroU64;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering, fence};

use anyhow::{Context, Result, bail, ensure};
use tracing::warn;

use super::ring_format::{
    MAX_PAYLOAD_WORDS, RawMmap, RingSpec, SLOT_VERSION_BYTES, decode_market_data,
    header_matches_spec, header_speed_mode, pack_instrument,
};
use crate::time::get_monotonic_timestamp_nanoseconds;
use crate::types::{Instrument, MarketData, MarketDataType, SpeedMode, Subscription};

/// Maximum subscribed messages dispatched from one ring in a single `poll` call so a burst on a
/// high-volume ring (e.g. `TRADE`) cannot starve a higher-priority ring (e.g. `BBO`).
const MAX_MESSAGES_PER_RING_POLL: usize = 64;
/// Upper bound on total slots inspected (including unsubscribed instruments) in one `poll` call.
const MAX_SLOTS_SCANNED_PER_RING_POLL: usize = 256;

/// Outcome of one bounded [`MarketDataReader::poll`] pass.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct PollOutcome {
    /// Subscribed messages handed to the caller's callback.
    pub handled: usize,
    /// `true` when at least one ring stopped at its per-poll batch or scan cap rather than
    /// catching up to the writer, so a sleeping reader should keep draining before parking.
    pub has_more: bool,
}

/// Fast O(1) instrument filter on a global SPMC ring: single-instrument rings compare one packed
/// `u64` in registers without touching a hash map.
enum InstrumentFilter {
    Single(u64, Instrument),
    Many(HashMap<u64, Instrument>),
}

impl InstrumentFilter {
    fn new(instruments: HashSet<Instrument>) -> Self {
        if instruments.len() == 1 {
            let instrument = *instruments.iter().next().expect("length is one");
            return Self::Single(pack_instrument(instrument), instrument);
        }
        Self::Many(
            instruments
                .into_iter()
                .map(|instrument| (pack_instrument(instrument), instrument))
                .collect(),
        )
    }

    #[inline]
    fn match_packed(&self, packed: u64) -> Option<Instrument> {
        match self {
            Self::Single(single_packed, instrument) => {
                (*single_packed == packed).then_some(*instrument)
            }
            Self::Many(by_packed) => by_packed.get(&packed).copied(),
        }
    }
}

/// One global SPMC ring mapped read-only (`PROT_READ`), filtered to this strategy's instruments.
struct RingReader {
    path: PathBuf,
    market_data_type: MarketDataType,
    expected_speed_mode: SpeedMode,
    spec: RingSpec,
    mapping: RawMmap,
    filter: InstrumentFilter,
    epoch: Cell<u64>,
    next_sequence: Cell<u64>,
}

impl RingReader {
    fn open(
        path: PathBuf,
        market_data_type: MarketDataType,
        instruments: HashSet<Instrument>,
        expected_speed_mode: SpeedMode,
    ) -> Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .open(&path)
            .with_context(|| format!("failed to open {}", path.display()))?;
        let spec = RingSpec::for_type(market_data_type);
        let expected_length = spec.file_length();
        let length = file.metadata()?.len();
        let displayed_path = path.display();
        ensure!(
            length == expected_length as u64,
            "{displayed_path} is {length} bytes, expected {expected_length}"
        );

        let mapping = RawMmap::map_read_only(file, expected_length)
            .with_context(|| format!("failed to map {}", path.display()))?;
        let header = mapping.header_ptr();
        header_matches_spec(header, &spec, expected_speed_mode)
            .with_context(|| format!("{} is not a valid market data ring", path.display()))?;
        let epoch = unsafe { (*header).epoch.load(Ordering::Acquire) };
        ensure!(epoch > 0, "{displayed_path} has not been initialized");
        let published_sequence = unsafe { (*header).published_sequence.load(Ordering::Acquire) };

        Ok(Self {
            path,
            market_data_type,
            expected_speed_mode,
            spec,
            mapping,
            filter: InstrumentFilter::new(instruments),
            epoch: Cell::new(epoch),
            next_sequence: Cell::new(published_sequence + 1),
        })
    }

    fn reset_to_latest(&self) {
        let header = self.mapping.header_ptr();
        let epoch = unsafe { (*header).epoch.load(Ordering::Acquire) };
        let published_sequence = unsafe { (*header).published_sequence.load(Ordering::Acquire) };
        self.epoch.set(epoch);
        self.next_sequence.set(published_sequence + 1);
    }

    /// Drains at most `MAX_MESSAGES_PER_RING_POLL` subscribed messages from this ring and returns
    /// how many were handed to `on_data` plus whether more slots may remain unread; messages for
    /// other instruments are skipped and not counted.
    fn poll<OnData: FnMut(&MarketData, NonZeroU64)>(
        &self,
        on_data: &mut OnData,
    ) -> Result<PollOutcome> {
        let header = self.mapping.header_ptr();
        // TODO: The epoch is only checked once at the start of each poll and is not part of the
        // slot version. A writer reset while an old reader is live can reuse the sequence numbers,
        // so that reader may decode data written under a new layout. Low priority: layout changes
        // are deployed with a full restart; resetting a ring while readers run is rare.
        let current_epoch = unsafe { (*header).epoch.load(Ordering::Acquire) };
        if current_epoch != self.epoch.get() {
            let path = self.path.display();
            let actual_speed_mode = header_speed_mode(header)?;
            if actual_speed_mode != self.expected_speed_mode {
                let expected_speed_mode = self.expected_speed_mode;
                bail!(
                    "{path} switched to {actual_speed_mode} mode, expected {expected_speed_mode}"
                );
            }
            let old_epoch = self.epoch.get();
            warn!("{path} epoch changed from {old_epoch} to {current_epoch}; resetting reader");
            self.reset_to_latest();
            return Ok(PollOutcome::default());
        }

        let mut handled = 0;
        let mut reached_limit = true;
        let payload_words = self.spec.payload_words;
        let slot_mask = self.spec.slot_mask();

        for _ in 0..MAX_SLOTS_SCANNED_PER_RING_POLL {
            let sequence = self.next_sequence.get();
            let expected_even = sequence * 2;
            let slot_index = ((sequence - 1) as usize) & slot_mask;
            let slot_ptr = self.mapping.slot_ptr(&self.spec, slot_index);
            let version_ptr = slot_ptr.cast::<AtomicU64>();
            let version_before = unsafe { (*version_ptr).load(Ordering::Acquire) };

            if version_before < expected_even {
                reached_limit = false;
                break;
            }
            if version_before > expected_even {
                let path = self.path.display();
                warn!("{path} overrun at sequence {sequence} (slot version {version_before})");
                self.reset_to_latest();
                reached_limit = false;
                break;
            }

            let payload_ptr = unsafe { slot_ptr.add(SLOT_VERSION_BYTES).cast::<AtomicU64>() };
            let word0 = unsafe { (*payload_ptr).load(Ordering::Relaxed) };
            let Some(instrument) = self.filter.match_packed(word0) else {
                fence(Ordering::Acquire);
                let version_after = unsafe { (*version_ptr).load(Ordering::Relaxed) };
                if version_after != version_before {
                    let path = self.path.display();
                    warn!("{path} torn read at sequence {sequence}; resetting reader");
                    self.reset_to_latest();
                    reached_limit = false;
                    break;
                }
                self.next_sequence.set(sequence + 1);
                continue;
            };

            // Copy remaining payload words via relaxed atomics into a stack buffer before
            // validating the seqlock version, so a concurrent overrun never materializes invalid
            // Rust values.
            let mut words = [0_u64; MAX_PAYLOAD_WORDS];
            words[0] = word0;
            for (index, word) in words.iter_mut().enumerate().take(payload_words).skip(1) {
                *word = unsafe { (*payload_ptr.add(index)).load(Ordering::Relaxed) };
            }
            fence(Ordering::Acquire);
            let version_after = unsafe { (*version_ptr).load(Ordering::Relaxed) };
            if version_after != version_before {
                let path = self.path.display();
                warn!("{path} torn read at sequence {sequence}; resetting reader");
                self.reset_to_latest();
                reached_limit = false;
                break;
            }

            let received_at_nanoseconds = get_monotonic_timestamp_nanoseconds();
            self.next_sequence.set(sequence + 1);

            let data = decode_market_data(self.market_data_type, instrument, &words)?;
            on_data(&data, received_at_nanoseconds);
            handled += 1;
            if handled >= MAX_MESSAGES_PER_RING_POLL {
                break;
            }
        }
        Ok(PollOutcome {
            handled,
            has_more: reached_limit,
        })
    }
}

/// Reads every global SPMC ring this strategy subscribes to in deterministic priority order,
/// filtering to subscribed instruments and handing each message by reference to the caller.
pub struct MarketDataReader {
    readers: Vec<RingReader>,
}

impl MarketDataReader {
    /// Opens each distinct ring path once, verifies its operating mode matches `speed_mode`, and
    /// registers every subscribed instrument on it.
    pub fn open(subscriptions: &[Subscription], speed_mode: SpeedMode) -> Result<Self> {
        let mut grouped: HashMap<PathBuf, (MarketDataType, HashSet<Instrument>)> = HashMap::new();
        for subscription in subscriptions {
            let market_data_type = subscription.topic.market_data_type;
            let entry = grouped
                .entry(subscription.path.clone())
                .or_insert_with(|| (market_data_type, HashSet::new()));
            let existing_type = entry.0;
            let displayed_path = subscription.path.display();
            ensure!(
                existing_type == market_data_type,
                "{displayed_path} cannot carry both {existing_type} and {market_data_type}"
            );
            entry.1.insert(subscription.topic.instrument);
        }

        let mut readers = Vec::with_capacity(grouped.len());
        for (path, (market_data_type, instruments)) in grouped {
            readers.push(RingReader::open(
                path,
                market_data_type,
                instruments,
                speed_mode,
            )?);
        }
        readers.sort_by(|left, right| {
            left.market_data_type
                .poll_priority()
                .cmp(&right.market_data_type.poll_priority())
                .then_with(|| left.path.cmp(&right.path))
        });
        Ok(Self { readers })
    }

    /// Dispatches up to a bounded batch of pending messages across all rings in priority order.
    /// Returns the number of subscribed messages passed to `on_data` and whether any ring stopped
    /// at its per-poll cap; messages for unsubscribed instruments are filtered out and not counted.
    pub fn poll<OnData: FnMut(&MarketData, NonZeroU64)>(
        &self,
        mut on_data: OnData,
    ) -> Result<PollOutcome> {
        let mut outcome = PollOutcome::default();
        for reader in &self.readers {
            let ring_outcome = reader.poll(&mut on_data)?;
            outcome.handled += ring_outcome.handled;
            outcome.has_more |= ring_outcome.has_more;
        }
        Ok(outcome)
    }
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;
    use crate::testing::{test_instrument, test_topic};
    use crate::types::{Currency, Exchange, UnderlyingType};

    fn subscription(path: PathBuf) -> Subscription {
        Subscription {
            topic: test_topic(
                test_instrument(
                    Exchange::Binance,
                    Currency::Btc,
                    Currency::Usdt,
                    UnderlyingType::Spot,
                ),
                MarketDataType::Bbo,
            ),
            path,
        }
    }

    #[test]
    fn reader_rejects_missing_unsized_and_unformatted_files() {
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let missing = subscription(directory.path().join("missing.dat"));
        assert!(MarketDataReader::open(&[missing], SpeedMode::LowSpeed).is_err());

        let unsized_path = directory.path().join("empty.dat");
        OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&unsized_path)
            .expect("file creation is expected to not fail");
        assert!(
            MarketDataReader::open(&[subscription(unsized_path)], SpeedMode::LowSpeed).is_err()
        );

        let unformatted_path = directory.path().join("zeros.dat");
        OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&unformatted_path)
            .expect("file creation is expected to not fail")
            .set_len(RingSpec::for_type(MarketDataType::Bbo).file_length() as u64)
            .expect("sizing the file is expected to not fail");
        let error = MarketDataReader::open(&[subscription(unformatted_path)], SpeedMode::LowSpeed)
            .err()
            .expect("a file without ring metadata is expected to be refused");
        assert!(format!("{error:#}").contains("not a valid market data ring"));
    }
}
