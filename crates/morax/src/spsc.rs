//! Bounded lock-free single-producer single-consumer (SPSC) ring buffer backed by `rtrb`.
//!
//! When the consumer runs unpinned (for example on a VPS or in tests), it can arm an optional
//! `Notify` doorbell so idle periods do not spin at 100% CPU; when pinned and busy-polling,
//! `wakeup_option` is `None` and sending has zero wakeup overhead.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use rtrb::{Consumer, Producer, PushError, RingBuffer};
use tokio::sync::Notify;

/// Returned when pushing into a full SPSC ring buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FullError<T>(pub T);

struct WakeupState {
    consumer_parked: AtomicBool,
    notify: Arc<Notify>,
}

/// Producer half of a bounded SPSC ring buffer.
pub struct SpscSender<T> {
    producer: Producer<T>,
    wakeup_option: Option<Arc<WakeupState>>,
}

/// Consumer half of a bounded SPSC ring buffer.
pub struct SpscReceiver<T> {
    consumer: Consumer<T>,
    wakeup_option: Option<Arc<WakeupState>>,
}

/// Creates a bounded lock-free SPSC ring buffer without wakeup notifications (for busy-polled
/// consumers such as Hot Core 1). `capacity` is rounded up to a power of two (minimum 2).
pub fn spsc_channel<T>(capacity: usize) -> (SpscSender<T>, SpscReceiver<T>) {
    let actual_capacity = capacity.max(2).next_power_of_two();
    let (producer, consumer) = RingBuffer::new(actual_capacity);
    (
        SpscSender {
            producer,
            wakeup_option: None,
        },
        SpscReceiver {
            consumer,
            wakeup_option: None,
        },
    )
}

/// Creates a bounded lock-free SPSC ring buffer paired with an async `Notify` handle so an
/// unpinned consumer can sleep when idle without missing items pushed by the producer.
pub fn spsc_channel_with_wakeup<T>(capacity: usize) -> (SpscSender<T>, SpscReceiver<T>) {
    let actual_capacity = capacity.max(2).next_power_of_two();
    let (producer, consumer) = RingBuffer::new(actual_capacity);
    let notify = Arc::new(Notify::new());
    let wakeup = Arc::new(WakeupState {
        consumer_parked: AtomicBool::new(false),
        notify: Arc::clone(&notify),
    });
    (
        SpscSender {
            producer,
            wakeup_option: Some(Arc::clone(&wakeup)),
        },
        SpscReceiver {
            consumer,
            wakeup_option: Some(wakeup),
        },
    )
}

impl<T> SpscSender<T> {
    /// The actual ring capacity after rounding up to a power of two.
    pub fn capacity(&self) -> usize {
        self.producer.buffer().capacity()
    }

    /// Returns `true` when the ring has no free slots. Because this is a single-producer ring,
    /// `false` guarantees the next [`Self::try_send`] will succeed.
    pub fn is_full(&self) -> bool {
        self.producer.is_full()
    }

    /// Enqueues `value` without blocking or allocating.
    pub fn try_send(&mut self, value: T) -> Result<(), FullError<T>> {
        self.producer
            .push(value)
            .map_err(|PushError::Full(value)| FullError(value))?;
        if let Some(wakeup) = &self.wakeup_option
            && wakeup.consumer_parked.swap(false, Ordering::AcqRel)
        {
            wakeup.notify.notify_one();
        }
        Ok(())
    }
}

impl<T> SpscReceiver<T> {
    /// Dequeues one item if available without blocking.
    pub fn try_recv(&mut self) -> Option<T> {
        self.consumer.pop().ok()
    }

    /// Marks the consumer as about to park and re-checks emptiness so no wakeup can be lost.
    /// Returns `true` if the queue is still empty and the caller may await its `Notify`.
    pub fn prepare_park(&mut self) -> bool {
        let Some(wakeup) = &self.wakeup_option else {
            return false;
        };
        wakeup.consumer_parked.store(true, Ordering::SeqCst);
        if !self.consumer.is_empty() {
            wakeup.consumer_parked.store(false, Ordering::Relaxed);
            return false;
        }
        true
    }

    /// The async doorbell this receiver parks on, if wakeups are enabled.
    pub fn wakeup_notify(&self) -> Option<Arc<Notify>> {
        self.wakeup_option
            .as_ref()
            .map(|wakeup| Arc::clone(&wakeup.notify))
    }
}

#[cfg(test)]
mod tests {
    use tokio::time::{Duration, timeout};

    use super::*;

    #[test]
    fn fifo_order_wraparound_and_capacity_bounds_hold() {
        let (mut sender, mut receiver) = spsc_channel::<u64>(4);
        assert_eq!(4, sender.capacity());
        assert_eq!(None, receiver.try_recv());

        assert!(!sender.is_full());
        for item in 0..4 {
            assert_eq!(Ok(()), sender.try_send(item));
        }
        assert!(sender.is_full());
        assert_eq!(Err(FullError(99)), sender.try_send(99));

        assert_eq!(Some(0), receiver.try_recv());
        assert!(!sender.is_full());
        assert_eq!(Some(1), receiver.try_recv());
        assert_eq!(Ok(()), sender.try_send(4));
        assert_eq!(Ok(()), sender.try_send(5));
        assert_eq!(Err(FullError(100)), sender.try_send(100));

        assert_eq!(Some(2), receiver.try_recv());
        assert_eq!(Some(3), receiver.try_recv());
        assert_eq!(Some(4), receiver.try_recv());
        assert_eq!(Some(5), receiver.try_recv());
        assert_eq!(None, receiver.try_recv());
        assert!(!receiver.prepare_park());
    }

    #[tokio::test]
    async fn parked_consumer_is_woken_when_producer_sends() {
        let (mut sender, mut receiver) = spsc_channel_with_wakeup::<u64>(4);
        let notify = receiver
            .wakeup_notify()
            .expect("a wakeup channel has a doorbell");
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
