//! Bounded lock-free single-producer single-consumer (SPSC) ring buffer for cross-core messaging.
//!
//! Producer and consumer indices sit on separate 64-byte cache lines to prevent false sharing
//! between the two hot cores. When the consumer runs unpinned (for example on a VPS or in tests),
//! it can arm an optional `Notify` doorbell so idle periods do not spin at 100% CPU; when pinned
//! and busy-polling, `parked` stays `false` and sending pays only a single L1 atomic load.

// AI TODO: 我们一定要手写SCSP吗? 就没有符合我们需求的, 直接能用的第三方库? scsp都手写的话, 我们需要维护的代码量也太大了吧
use std::cell::UnsafeCell;
use std::mem::MaybeUninit;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use tokio::sync::Notify;

#[repr(align(64))]
struct CacheLineIndex(AtomicUsize);

/// Returned when pushing into a full SPSC ring buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FullError<T>(pub T);

struct RingShared<T> {
    slots: Box<[UnsafeCell<MaybeUninit<T>>]>,
    mask: usize,
    write_index: CacheLineIndex,
    read_index: CacheLineIndex,
    consumer_parked: AtomicBool,
    notify_option: Option<Arc<Notify>>,
}

// SAFETY: `SpscSender` and `SpscReceiver` each hold unique ownership of their half of the ring,
// and elements crossing the ring are `T: Send`.
unsafe impl<T: Send> Send for RingShared<T> {}
unsafe impl<T: Send> Sync for RingShared<T> {}

impl<T> Drop for RingShared<T> {
    fn drop(&mut self) {
        let read_index = *self.read_index.0.get_mut();
        let write_index = *self.write_index.0.get_mut();
        let mut current = read_index;
        while current != write_index {
            let slot_index = current & self.mask;
            // SAFETY: Every slot in `[read_index, write_index)` was initialized by the producer
            // and never consumed, and `Drop` has exclusive `&mut self` access.
            unsafe {
                (*self.slots[slot_index].get()).assume_init_drop();
            }
            current = current.wrapping_add(1);
        }
    }
}

/// Producer half of a bounded SPSC ring buffer.
pub struct SpscSender<T> {
    shared: Arc<RingShared<T>>,
    cached_read_index: usize,
}

/// Consumer half of a bounded SPSC ring buffer.
pub struct SpscReceiver<T> {
    shared: Arc<RingShared<T>>,
    cached_write_index: usize,
}

/// Creates a bounded lock-free SPSC ring buffer without wakeup notifications (for busy-polled
/// consumers such as Hot Core 1). `capacity` is rounded up to a power of two (minimum 2).
pub fn spsc_channel<T>(capacity: usize) -> (SpscSender<T>, SpscReceiver<T>) {
    build_channel(capacity, None)
}

/// Creates a bounded lock-free SPSC ring buffer paired with an async `Notify` handle so an
/// unpinned consumer can sleep when idle without missing items pushed by the producer.
pub fn spsc_channel_with_wakeup<T>(
    capacity: usize,
) -> (SpscSender<T>, SpscReceiver<T>, Arc<Notify>) {
    let notify = Arc::new(Notify::new());
    let (sender, receiver) = build_channel(capacity, Some(Arc::clone(&notify)));
    (sender, receiver, notify)
}

fn build_channel<T>(
    requested_capacity: usize,
    notify_option: Option<Arc<Notify>>,
) -> (SpscSender<T>, SpscReceiver<T>) {
    let actual_capacity = requested_capacity.max(2).next_power_of_two();
    let slots = (0..actual_capacity)
        .map(|_| UnsafeCell::new(MaybeUninit::uninit()))
        .collect::<Vec<_>>()
        .into_boxed_slice();
    let shared = Arc::new(RingShared {
        slots,
        mask: actual_capacity - 1,
        write_index: CacheLineIndex(AtomicUsize::new(0)),
        read_index: CacheLineIndex(AtomicUsize::new(0)),
        consumer_parked: AtomicBool::new(false),
        notify_option,
    });
    (
        SpscSender {
            shared: Arc::clone(&shared),
            cached_read_index: 0,
        },
        SpscReceiver {
            shared,
            cached_write_index: 0,
        },
    )
}

impl<T> SpscSender<T> {
    pub fn capacity(&self) -> usize {
        self.shared.mask + 1
    }

    /// Enqueues `value` without blocking or allocating.
    pub fn try_send(&mut self, value: T) -> Result<(), FullError<T>> {
        let capacity = self.capacity();
        let write_index = self.shared.write_index.0.load(Ordering::Relaxed);
        if write_index.wrapping_sub(self.cached_read_index) == capacity {
            self.cached_read_index = self.shared.read_index.0.load(Ordering::Acquire);
            if write_index.wrapping_sub(self.cached_read_index) == capacity {
                return Err(FullError(value));
            }
        }
        let slot_index = write_index & self.shared.mask;
        // SAFETY: `write_index - read_index < capacity`, so the consumer is not reading this slot.
        unsafe {
            (*self.shared.slots[slot_index].get()).write(value);
        }
        self.shared
            .write_index
            .0
            .store(write_index.wrapping_add(1), Ordering::Release);
        if let Some(notify) = &self.shared.notify_option
            && self.shared.consumer_parked.swap(false, Ordering::AcqRel)
        {
            notify.notify_one();
        }
        Ok(())
    }
}

impl<T> SpscReceiver<T> {
    /// Dequeues one item if available without blocking.
    pub fn try_recv(&mut self) -> Option<T> {
        let read_index = self.shared.read_index.0.load(Ordering::Relaxed);
        if read_index == self.cached_write_index {
            self.cached_write_index = self.shared.write_index.0.load(Ordering::Acquire);
            if read_index == self.cached_write_index {
                return None;
            }
        }
        let slot_index = read_index & self.shared.mask;
        // SAFETY: `read_index != write_index` after Acquire load, so the producer finished writing
        // this slot and will not overwrite it until `read_index` advances with Release.
        let value = unsafe { (*self.shared.slots[slot_index].get()).assume_init_read() };
        self.shared
            .read_index
            .0
            .store(read_index.wrapping_add(1), Ordering::Release);
        Some(value)
    }

    /// Marks the consumer as about to park and re-checks emptiness so no wakeup can be lost.
    /// Returns `true` if the queue is still empty and the caller may await its `Notify`.
    pub fn prepare_park(&mut self) -> bool {
        self.shared.consumer_parked.store(true, Ordering::SeqCst);
        let read_index = self.shared.read_index.0.load(Ordering::Relaxed);
        let write_index = self.shared.write_index.0.load(Ordering::SeqCst);
        self.cached_write_index = write_index;
        if read_index != write_index {
            self.shared.consumer_parked.store(false, Ordering::Relaxed);
            return false;
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tokio::time::{Duration, timeout};

    use super::*;

    #[test]
    fn fifo_order_wraparound_and_capacity_bounds_hold() {
        let (mut sender, mut receiver) = spsc_channel::<u64>(4);
        assert_eq!(4, sender.capacity());
        assert_eq!(None, receiver.try_recv());

        for item in 0..4 {
            assert_eq!(Ok(()), sender.try_send(item));
        }
        assert_eq!(Err(FullError(99)), sender.try_send(99));

        assert_eq!(Some(0), receiver.try_recv());
        assert_eq!(Some(1), receiver.try_recv());
        assert_eq!(Ok(()), sender.try_send(4));
        assert_eq!(Ok(()), sender.try_send(5));
        assert_eq!(Err(FullError(100)), sender.try_send(100));

        assert_eq!(Some(2), receiver.try_recv());
        assert_eq!(Some(3), receiver.try_recv());
        assert_eq!(Some(4), receiver.try_recv());
        assert_eq!(Some(5), receiver.try_recv());
        assert_eq!(None, receiver.try_recv());
    }

    #[test]
    fn dropping_non_empty_channel_drops_remaining_elements_once() {
        struct DropCounter(Arc<AtomicUsize>);
        impl Drop for DropCounter {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }

        let drops = Arc::new(AtomicUsize::new(0));
        {
            let (mut sender, mut receiver) = spsc_channel(4);
            for _ in 0..3 {
                assert!(sender.try_send(DropCounter(Arc::clone(&drops))).is_ok());
            }
            drop(receiver.try_recv());
            assert_eq!(1, drops.load(Ordering::Relaxed));
        }
        assert_eq!(3, drops.load(Ordering::Relaxed));
    }

    #[tokio::test]
    async fn parked_consumer_is_woken_when_producer_sends() {
        let (mut sender, mut receiver, notify) = spsc_channel_with_wakeup::<u64>(4);
        assert!(receiver.prepare_park());
        let notified = notify.notified();
        assert_eq!(Ok(()), sender.try_send(42));
        timeout(Duration::from_millis(50), notified)
            .await
            .expect("the producer wakes a parked consumer");
        assert!(!receiver.prepare_park(), "non-empty queue refuses to park");
        assert_eq!(Some(42), receiver.try_recv());
    }
}
