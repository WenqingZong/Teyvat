//! One venue's local order book: a snapshot plus the diffs that follow it.
//!
//! Exchange-agnostic: a connector feeds it its venue's snapshots and diffs and gets back the top
//! `ORDER_BOOK_DEPTH` levels to publish. Nothing here knows a venue's wire format.
//!
//! Both sides are stored in contiguous sorted `Vec<PriceLevel>` arrays with the **best price at
//! the end** (`bids` ascending, `asks` descending), so top-of-book updates touch the tail with
//! minimal shifting and top-N extraction is a simple reverse slice.

use std::cmp::Reverse;
use std::collections::VecDeque;
use std::num::NonZeroU64;

use thiserror::Error;

use layline::types::{
    FixedDecimal, Instrument, LatencyMetric, ORDER_BOOK_DEPTH, OrderBook, PriceLevel,
};

/// A snapshot normally takes a few hundred milliseconds; this many updates means something is wrong.
const MAX_BUFFERED_UPDATES: usize = 1024;
/// Maximum price levels retained per side (`1000` levels = `16 KiB` per side, fitting in L1/L2
/// cache and matching Binance's 1000-level initial snapshot). Updates deeper than the 1000th level
/// are skipped in O(1) without binary search or `memmove`.
const MAX_TRACKED_LEVELS: usize = 1000;
/// Extra slack before batch-pruning far-from-mid levels, amortizing front-drain shifts.
const PRUNE_SLACK: usize = 64;
const INITIAL_SIDE_CAPACITY: usize = MAX_TRACKED_LEVELS + PRUNE_SLACK;

/// A full book from the venue. Applying it resets the local book to these levels.
#[derive(Clone, Debug)]
pub(crate) struct OrderBookSnapshot {
    /// The venue's sequence at the snapshot; updates up to it are already included.
    pub(crate) sequence: u64,
    /// The venue's time for the snapshot, if it has one; REST snapshots usually do not.
    pub(crate) exchange_time_nanoseconds: Option<NonZeroU64>,
    /// The snapshot's latency metric, used when the book publishes with no later diff.
    pub(crate) latency_metric: LatencyMetric,
    pub(crate) bids: Vec<PriceLevel>,
    pub(crate) asks: Vec<PriceLevel>,
}

/// A diff that changes the book over `first_sequence` through `last_sequence`, inclusive.
#[derive(Clone, Debug)]
pub(crate) struct OrderBookUpdate {
    pub(crate) first_sequence: u64,
    pub(crate) last_sequence: u64,
    pub(crate) exchange_time_nanoseconds: Option<NonZeroU64>,
    pub(crate) latency_metric: LatencyMetric,
    pub(crate) bids: Vec<PriceLevel>,
    pub(crate) asks: Vec<PriceLevel>,
}

/// Why a snapshot cannot be applied; the caller should fetch a newer one or wait for diffs.
#[derive(Debug, Eq, Error, PartialEq)]
pub(crate) enum OrderBookError {
    #[error("no buffered updates yet to overlap snapshot sequence {snapshot_sequence}")]
    NoBufferedUpdates { snapshot_sequence: u64 },
    #[error(
        "the snapshot ends at sequence {snapshot_sequence}, ahead of the latest buffered update {last_buffered_sequence}"
    )]
    SnapshotAhead {
        snapshot_sequence: u64,
        last_buffered_sequence: u64,
    },
    #[error(
        "the snapshot ends at sequence {snapshot_sequence}, before the buffered update starting at {first_sequence}"
    )]
    StaleSnapshot {
        snapshot_sequence: u64,
        first_sequence: u64,
    },
    #[error(
        "applying the snapshot produced a crossed book (best bid {best_bid} >= best ask {best_ask})"
    )]
    CrossedBook {
        best_bid: FixedDecimal,
        best_ask: FixedDecimal,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum OrderBookUpdateOutcome {
    Published {
        exchange_time_nanoseconds: Option<NonZeroU64>,
        latency_metric: LatencyMetric,
    },
    Buffered,
    /// The book has a gap or its buffer overflowed; fetch a fresh snapshot.
    NeedsSnapshot,
    /// Applying the update crossed the book (`best_bid >= best_ask`); reset and resync.
    CrossedBook {
        best_bid: FixedDecimal,
        best_ask: FixedDecimal,
    },
    /// Older than what the book already applied.
    Ignored,
}

/// The full-depth local book behind a published [`OrderBook`]: a snapshot plus the diffs after it.
#[derive(Debug)]
pub(crate) struct OrderBookState {
    instrument: Instrument,
    /// Sorted ascending by price so the best bid is at `bids.last()`.
    bids: Vec<PriceLevel>,
    /// Sorted descending by price so the best ask is at `asks.last()`.
    asks: Vec<PriceLevel>,
    last_sequence: u64,
    synced: bool,
    buffered: VecDeque<OrderBookUpdate>,
}

impl OrderBookState {
    pub(crate) fn new(instrument: Instrument) -> Self {
        Self {
            instrument,
            bids: Vec::with_capacity(INITIAL_SIDE_CAPACITY),
            asks: Vec::with_capacity(INITIAL_SIDE_CAPACITY),
            last_sequence: 0,
            synced: false,
            buffered: VecDeque::new(),
        }
    }

    pub(crate) fn is_synced(&self) -> bool {
        self.synced
    }

    pub(crate) fn has_buffered_updates(&self) -> bool {
        !self.buffered.is_empty()
    }

    pub(crate) fn last_sequence(&self) -> u64 {
        self.last_sequence
    }

    /// Empties the book so the next snapshot starts a new sync.
    pub(crate) fn reset(&mut self) {
        self.bids.clear();
        self.asks.clear();
        self.last_sequence = 0;
        self.synced = false;
        self.buffered.clear();
    }

    /// Replaces the book with `snapshot`, then applies every buffered update that follows it.
    ///
    /// Requires at least one buffered WebSocket update overlapping `snapshot.sequence`
    /// (`last_buffered.last_sequence >= snapshot.sequence` and no gap above `snapshot.sequence`).
    /// If validation fails, the state is left untouched (except on crossed book, which resets).
    pub(crate) fn apply_snapshot(
        &mut self,
        snapshot: OrderBookSnapshot,
    ) -> Result<OrderBook, OrderBookError> {
        let Some(last_buffered) = self.buffered.back() else {
            return Err(OrderBookError::NoBufferedUpdates {
                snapshot_sequence: snapshot.sequence,
            });
        };
        if last_buffered.last_sequence < snapshot.sequence {
            return Err(OrderBookError::SnapshotAhead {
                snapshot_sequence: snapshot.sequence,
                last_buffered_sequence: last_buffered.last_sequence,
            });
        }
        let mut expected_sequence = snapshot.sequence;
        for update in &self.buffered {
            if update.last_sequence <= expected_sequence {
                continue;
            }
            if update.first_sequence > expected_sequence + 1 {
                return Err(OrderBookError::StaleSnapshot {
                    snapshot_sequence: snapshot.sequence,
                    first_sequence: update.first_sequence,
                });
            }
            expected_sequence = update.last_sequence;
        }

        load_snapshot_side(&mut self.bids, &snapshot.bids, true);
        load_snapshot_side(&mut self.asks, &snapshot.asks, false);
        self.last_sequence = snapshot.sequence;
        self.synced = false;

        let mut last_update_option = None;
        while let Some(update) = self.buffered.pop_front() {
            if update.last_sequence <= self.last_sequence {
                continue;
            }
            apply_side_levels(&mut self.bids, update.bids.iter().copied(), true);
            apply_side_levels(&mut self.asks, update.asks.iter().copied(), false);
            self.last_sequence = update.last_sequence;
            last_update_option = Some(update);
        }

        if let Some((best_bid, best_ask)) = self.crossed_prices() {
            self.reset();
            return Err(OrderBookError::CrossedBook { best_bid, best_ask });
        }

        self.synced = true;
        Ok(match last_update_option {
            Some(update) => {
                self.order_book(update.exchange_time_nanoseconds, update.latency_metric)
            }
            None => self.order_book(snapshot.exchange_time_nanoseconds, snapshot.latency_metric),
        })
    }

    /// Applies a buffered/owned diff (used while syncing or in tests/reconciliation).
    pub(crate) fn apply_update(&mut self, update: OrderBookUpdate) -> OrderBookUpdateOutcome {
        if !self.synced {
            if self.buffered.len() >= MAX_BUFFERED_UPDATES {
                self.buffered.clear();
                return OrderBookUpdateOutcome::NeedsSnapshot;
            }
            self.buffered.push_back(update);
            return OrderBookUpdateOutcome::Buffered;
        }
        if update.last_sequence <= self.last_sequence {
            return OrderBookUpdateOutcome::Ignored;
        }
        if update.first_sequence > self.last_sequence + 1 {
            self.reset();
            self.buffered.push_back(update);
            return OrderBookUpdateOutcome::NeedsSnapshot;
        }
        apply_side_levels(&mut self.bids, update.bids.iter().copied(), true);
        apply_side_levels(&mut self.asks, update.asks.iter().copied(), false);
        self.last_sequence = update.last_sequence;
        if let Some((best_bid, best_ask)) = self.crossed_prices() {
            self.reset();
            return OrderBookUpdateOutcome::CrossedBook { best_bid, best_ask };
        }
        OrderBookUpdateOutcome::Published {
            exchange_time_nanoseconds: update.exchange_time_nanoseconds,
            latency_metric: update.latency_metric,
        }
    }

    /// Zero-allocation fast path for live diffs on an already-synced book: streams decoded levels
    /// directly from the wire iterator into the sorted arrays without allocating temporary `Vec`s.
    ///
    /// Precondition: `self.is_synced()` is true. Returns `NeedsSnapshot` (after resetting and
    /// buffering the gap update) if `first_sequence > self.last_sequence + 1`.
    pub(crate) fn apply_synced_update(
        &mut self,
        first_sequence: u64,
        last_sequence: u64,
        exchange_time_nanoseconds: Option<NonZeroU64>,
        latency_metric: LatencyMetric,
        bids: impl IntoIterator<Item = PriceLevel>,
        asks: impl IntoIterator<Item = PriceLevel>,
    ) -> OrderBookUpdateOutcome {
        debug_assert!(self.synced, "apply_synced_update requires a synced book");
        if last_sequence <= self.last_sequence {
            return OrderBookUpdateOutcome::Ignored;
        }
        if first_sequence > self.last_sequence + 1 {
            self.reset();
            self.buffered.push_back(OrderBookUpdate {
                first_sequence,
                last_sequence,
                exchange_time_nanoseconds,
                latency_metric,
                bids: bids.into_iter().collect(),
                asks: asks.into_iter().collect(),
            });
            return OrderBookUpdateOutcome::NeedsSnapshot;
        }
        apply_side_levels(&mut self.bids, bids, true);
        apply_side_levels(&mut self.asks, asks, false);
        self.last_sequence = last_sequence;
        if let Some((best_bid, best_ask)) = self.crossed_prices() {
            self.reset();
            return OrderBookUpdateOutcome::CrossedBook { best_bid, best_ask };
        }
        OrderBookUpdateOutcome::Published {
            exchange_time_nanoseconds,
            latency_metric,
        }
    }

    /// Whether the published top `ORDER_BOOK_DEPTH` bids and asks match `other` exactly.
    pub(crate) fn top_levels_match(&self, other: &Self) -> bool {
        let depth = ORDER_BOOK_DEPTH as usize;
        self.bids
            .iter()
            .rev()
            .take(depth)
            .eq(other.bids.iter().rev().take(depth))
            && self
                .asks
                .iter()
                .rev()
                .take(depth)
                .eq(other.asks.iter().rev().take(depth))
    }

    /// The top `ORDER_BOOK_DEPTH` levels, stamped by the caller with the exchange time and latency.
    pub(crate) fn order_book(
        &self,
        exchange_time_nanoseconds: Option<NonZeroU64>,
        latency_metric: LatencyMetric,
    ) -> OrderBook {
        let mut bid_levels = [PriceLevel::EMPTY; ORDER_BOOK_DEPTH as usize];
        let mut ask_levels = [PriceLevel::EMPTY; ORDER_BOOK_DEPTH as usize];
        let bid_count = fill_levels(&mut bid_levels, self.bids.iter().rev().copied());
        let ask_count = fill_levels(&mut ask_levels, self.asks.iter().rev().copied());
        OrderBook {
            instrument: self.instrument,
            exchange_time_nanoseconds,
            latency_metric,
            bid_levels,
            ask_levels,
            bid_count,
            ask_count,
            sequence: self.last_sequence,
        }
    }

    fn crossed_prices(&self) -> Option<(FixedDecimal, FixedDecimal)> {
        let best_bid = self.bids.last()?;
        let best_ask = self.asks.last()?;
        (best_bid.price >= best_ask.price).then_some((best_bid.price, best_ask.price))
    }
}

fn fill_levels(
    destination: &mut [PriceLevel; ORDER_BOOK_DEPTH as usize],
    levels: impl Iterator<Item = PriceLevel>,
) -> u8 {
    let mut count = 0;
    for (slot, level) in destination.iter_mut().zip(levels) {
        *slot = level;
        count += 1;
    }
    count
}

fn load_snapshot_side(destination: &mut Vec<PriceLevel>, source: &[PriceLevel], ascending: bool) {
    destination.clear();
    // Venue REST snapshots arrive best-first (`bids` descending, `asks` ascending), so reversing
    // puts them directly into our best-last order without an O(N log N) sort in the normal case.
    destination.extend(
        source
            .iter()
            .rev()
            .copied()
            .filter(|level| !level.size.is_zero()),
    );
    if ascending {
        if !destination.is_sorted_by(|left, right| left.price < right.price) {
            destination.sort_unstable_by_key(|level| level.price);
        }
    } else if !destination.is_sorted_by(|left, right| left.price > right.price) {
        destination.sort_unstable_by_key(|level| Reverse(level.price));
    }
    if destination.len() > MAX_TRACKED_LEVELS {
        let excess = destination.len() - MAX_TRACKED_LEVELS;
        destination.drain(0..excess);
    }
}

fn apply_side_levels(
    side: &mut Vec<PriceLevel>,
    levels: impl IntoIterator<Item = PriceLevel>,
    ascending: bool,
) {
    for level in levels {
        if side.len() >= MAX_TRACKED_LEVELS {
            let worst_tracked = side[0].price;
            let worse_than_tracked = if ascending {
                level.price < worst_tracked
            } else {
                level.price > worst_tracked
            };
            if worse_than_tracked {
                continue;
            }
        }
        let position = if ascending {
            side.binary_search_by(|existing| existing.price.cmp(&level.price))
        } else {
            side.binary_search_by(|existing| level.price.cmp(&existing.price))
        };
        match (position, level.size.is_zero()) {
            (Ok(index), true) => {
                side.remove(index);
            }
            (Ok(index), false) => {
                side[index].size = level.size;
            }
            (Err(_), true) => {}
            (Err(index), false) => {
                side.insert(index, level);
            }
        }
    }
    if side.len() > MAX_TRACKED_LEVELS + PRUNE_SLACK {
        let excess = side.len() - MAX_TRACKED_LEVELS;
        side.drain(0..excess);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use layline::testing::test_instrument;
    use layline::types::{Currency, Exchange, UnderlyingType};

    fn fixed(text: &str) -> FixedDecimal {
        text.parse().expect("valid test fixed decimal")
    }

    fn instrument() -> Instrument {
        test_instrument(
            Exchange::Binance,
            Currency::Btc,
            Currency::Usdt,
            UnderlyingType::Spot,
        )
    }

    fn levels(levels: &[(FixedDecimal, FixedDecimal)]) -> Vec<PriceLevel> {
        levels
            .iter()
            .map(|(price, size)| PriceLevel {
                price: *price,
                size: *size,
            })
            .collect()
    }

    fn snapshot(
        sequence: u64,
        bids: &[(FixedDecimal, FixedDecimal)],
        asks: &[(FixedDecimal, FixedDecimal)],
    ) -> OrderBookSnapshot {
        OrderBookSnapshot {
            sequence,
            exchange_time_nanoseconds: None,
            latency_metric: LatencyMetric::new(NonZeroU64::new(1).expect("not zero")),
            bids: levels(bids),
            asks: levels(asks),
        }
    }

    fn update(
        first_sequence: u64,
        last_sequence: u64,
        bids: &[(FixedDecimal, FixedDecimal)],
        asks: &[(FixedDecimal, FixedDecimal)],
    ) -> OrderBookUpdate {
        OrderBookUpdate {
            first_sequence,
            last_sequence,
            exchange_time_nanoseconds: Some(NonZeroU64::new(2).expect("not zero")),
            latency_metric: LatencyMetric::new(NonZeroU64::new(3).expect("not zero")),
            bids: levels(bids),
            asks: levels(asks),
        }
    }

    fn synced_state(
        sequence: u64,
        bids: &[(FixedDecimal, FixedDecimal)],
        asks: &[(FixedDecimal, FixedDecimal)],
    ) -> (OrderBookState, OrderBook) {
        let mut state = OrderBookState::new(instrument());
        assert_eq!(
            OrderBookUpdateOutcome::Buffered,
            state.apply_update(update(sequence, sequence, &[], &[]))
        );
        let order_book = state
            .apply_snapshot(snapshot(sequence, bids, asks))
            .expect("snapshot with matching buffered sequence syncs");
        (state, order_book)
    }

    #[test]
    fn empty_buffer_snapshot_is_refused() {
        let mut state = OrderBookState::new(instrument());
        let error = state
            .apply_snapshot(snapshot(
                5,
                &[(fixed("100"), fixed("1"))],
                &[(fixed("101"), fixed("1"))],
            ))
            .expect_err("snapshot without buffered diffs must be refused");
        assert_eq!(
            OrderBookError::NoBufferedUpdates {
                snapshot_sequence: 5
            },
            error
        );
        assert!(!state.is_synced());
    }

    #[test]
    fn snapshot_ahead_of_buffered_updates_is_refused() {
        let mut state = OrderBookState::new(instrument());
        state.apply_update(update(1, 3, &[], &[]));
        let error = state
            .apply_snapshot(snapshot(
                5,
                &[(fixed("100"), fixed("1"))],
                &[(fixed("101"), fixed("1"))],
            ))
            .expect_err("snapshot ahead of buffered updates must be refused");
        assert_eq!(
            OrderBookError::SnapshotAhead {
                snapshot_sequence: 5,
                last_buffered_sequence: 3,
            },
            error
        );
    }

    #[test]
    fn snapshot_and_overlapping_updates_become_a_book() {
        let mut state = OrderBookState::new(instrument());
        assert_eq!(
            OrderBookUpdateOutcome::Buffered,
            state.apply_update(update(2, 3, &[], &[(fixed("101"), fixed("2"))]))
        );
        let order_book = state
            .apply_snapshot(snapshot(
                2,
                &[(fixed("100"), fixed("1"))],
                &[(fixed("101"), fixed("1"))],
            ))
            .expect("the snapshot overlaps");
        assert_eq!(1, order_book.bids().len());
        assert_eq!(1, order_book.asks().len());
        assert_eq!(fixed("2"), order_book.asks()[0].size);
        assert_eq!(3, order_book.sequence);
        assert_eq!(
            Some(NonZeroU64::new(2).expect("not zero")),
            order_book.exchange_time_nanoseconds
        );
    }

    #[test]
    fn a_snapshot_only_book_keeps_the_snapshot_latency_metric() {
        let latency_metric = LatencyMetric::new_with_wall_time(
            NonZeroU64::new(1_000).expect("not zero"),
            NonZeroU64::new(2_000).expect("not zero"),
        );
        let mut state = OrderBookState::new(instrument());
        // A snapshot needs a buffered update covering its sequence; this one is already covered,
        // so the published book is the snapshot alone and keeps its latency metric.
        assert_eq!(
            OrderBookUpdateOutcome::Buffered,
            state.apply_update(update(1, 1, &[], &[]))
        );
        let mut snapshot = snapshot(
            1,
            &[(fixed("100"), fixed("1"))],
            &[(fixed("101"), fixed("1"))],
        );
        snapshot.latency_metric = latency_metric;
        let order_book = state
            .apply_snapshot(snapshot)
            .expect("the snapshot is ready");
        assert_eq!(None, order_book.exchange_time_nanoseconds);
        assert_eq!(latency_metric, order_book.latency_metric);
    }

    #[test]
    fn a_gap_makes_the_book_ask_for_a_new_snapshot() {
        let (mut state, _) = synced_state(
            5,
            &[(fixed("100"), fixed("1"))],
            &[(fixed("101"), fixed("1"))],
        );
        assert_eq!(
            OrderBookUpdateOutcome::NeedsSnapshot,
            state.apply_update(update(7, 8, &[], &[]))
        );
    }

    #[test]
    fn an_update_already_in_the_snapshot_is_ignored() {
        let (mut state, _) = synced_state(
            5,
            &[(fixed("100"), fixed("1"))],
            &[(fixed("101"), fixed("1"))],
        );
        assert_eq!(
            OrderBookUpdateOutcome::Ignored,
            state.apply_update(update(4, 5, &[], &[]))
        );
    }

    #[test]
    fn zero_quantity_removes_a_level_on_zero_alloc_synced_path() {
        let (mut state, _) = synced_state(
            1,
            &[(fixed("100"), fixed("1"))],
            &[(fixed("101"), fixed("1"))],
        );
        let outcome = state.apply_synced_update(
            2,
            2,
            Some(NonZeroU64::new(2).expect("not zero")),
            LatencyMetric::new(NonZeroU64::new(3).expect("not zero")),
            [PriceLevel {
                price: fixed("100"),
                size: FixedDecimal::ZERO,
            }],
            [],
        );
        let OrderBookUpdateOutcome::Published {
            exchange_time_nanoseconds,
            latency_metric,
        } = outcome
        else {
            panic!("the update is expected to publish");
        };
        let order_book = state.order_book(exchange_time_nanoseconds, latency_metric);
        assert!(order_book.bids().is_empty());
    }

    #[test]
    fn crossed_book_resets_and_reports_error() {
        let (mut state, _) = synced_state(
            1,
            &[(fixed("100"), fixed("1"))],
            &[(fixed("101"), fixed("1"))],
        );
        assert_eq!(
            OrderBookUpdateOutcome::CrossedBook {
                best_bid: fixed("102"),
                best_ask: fixed("101"),
            },
            state.apply_update(update(2, 2, &[(fixed("102"), fixed("1"))], &[]))
        );
        assert!(!state.is_synced());
    }

    #[test]
    fn the_ten_best_levels_are_published() {
        let bids: Vec<_> = (0..20_i64)
            .map(|index| {
                (
                    FixedDecimal::from_i64(100 - index).expect("valid"),
                    FixedDecimal::ONE,
                )
            })
            .collect();
        let asks: Vec<_> = (0..20_i64)
            .map(|index| {
                (
                    FixedDecimal::from_i64(101 + index).expect("valid"),
                    FixedDecimal::ONE,
                )
            })
            .collect();
        let (_, order_book) = synced_state(1, &bids, &asks);
        assert_eq!(10, order_book.bids().len());
        assert_eq!(10, order_book.asks().len());
        assert_eq!(fixed("100"), order_book.bids()[0].price);
        assert_eq!(fixed("91"), order_book.bids()[9].price);
        assert_eq!(fixed("101"), order_book.asks()[0].price);
        assert_eq!(fixed("110"), order_book.asks()[9].price);
    }

    #[test]
    fn a_snapshot_older_than_the_buffered_updates_is_refused() {
        let mut state = OrderBookState::new(instrument());
        state.apply_update(update(10, 11, &[], &[]));
        let error = state
            .apply_snapshot(snapshot(5, &[], &[]))
            .expect_err("the snapshot is older than the buffered updates");
        assert_eq!(
            OrderBookError::StaleSnapshot {
                snapshot_sequence: 5,
                first_sequence: 10,
            },
            error
        );
    }
}
