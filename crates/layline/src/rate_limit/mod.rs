//! Rate limiters for exchange REST and order-entry traffic.
//!
//! A venue documents its limit as a number of requests, or of weight, per window. The window is
//! either fixed, resetting on absolute boundaries, or sliding, looking back one whole window from
//! the request. Both limiters answer one question: may this request be sent now, and if not, when.
//! They are synchronous, async-runtime-agnostic (`std::time::Instant`), and keep their state
//! behind a mutex so one limiter can be shared between threads, while exclusive (`&mut self`)
//! callers inspect and acquire without locking.

mod fixed_window;
mod sliding_window;

use std::num::NonZeroU32;
use std::time::{Duration, Instant};

pub use fixed_window::FixedWindow;
pub use sliding_window::SlidingWindow;

/// A request's cost in a venue's own unit.
///
/// One for a venue that counts requests, and the weight the venue documents for a weight-based
/// limit. It is never zero: every request costs something.
pub type RequestWeight = NonZeroU32;

/// The percentage of a venue's documented capacity that a limiter actually allows.
const CAPACITY_SAFETY_PERCENT: u32 = 95;

/// Decides whether one request may be sent now.
///
/// `weight` is the request's cost in the venue's own unit: one per request for a venue that counts
/// requests, the weight the venue documents for a weight-based limit. Every attempt pays,
/// including a retry.
pub trait RateLimiter: Send + Sync {
    /// Reserves `weight` at `now`, or reports the earliest `Instant` at which the same request
    /// fits. The caller waits until then, unless that is past its own deadline.
    fn try_acquire_at(&self, now: Instant, weight: RequestWeight) -> Result<(), Instant>;

    /// Reserves `weight` at `Instant::now()`, or reports the earliest `Instant` at which the same
    /// request fits.
    fn try_acquire(&self, weight: RequestWeight) -> Result<(), Instant> {
        self.try_acquire_at(Instant::now(), weight)
    }
}

/// Keeps the share of a documented capacity that the limiters allow. A capacity is a count of
/// requests or weight per window, so the multiplication stays far below `u32::MAX`.
fn discounted_capacity(documented: RequestWeight) -> RequestWeight {
    let discounted = documented.get() * CAPACITY_SAFETY_PERCENT / 100;
    RequestWeight::new(discounted.max(1)).expect("a capacity is at least one")
}

/// Checks a window a caller configured. Window boundaries are computed in nanoseconds, so the
/// window must fit in a `u64`.
fn validate_window(window: Duration) {
    assert!(!window.is_zero(), "a rate limit window is not zero");
    assert!(
        u64::try_from(window.as_nanos()).is_ok(),
        "a rate limit window is shorter than u64::MAX nanoseconds"
    );
}

/// Rejects a request that could never fit. Its weight is a property of the endpoint, so this is a
/// configuration error: without the check the caller would wait for a window that never comes.
fn assert_weight_within_capacity(weight: RequestWeight, capacity: RequestWeight) {
    assert!(
        weight <= capacity,
        "a request weight must not exceed the window capacity, or the request can never be allowed"
    );
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;
    use std::time::Duration;

    use super::*;

    fn nonzero(value: u32) -> RequestWeight {
        NonZeroU32::new(value).expect("the test value is not zero")
    }

    #[test]
    fn the_safety_margin_keeps_ninety_five_percent() {
        assert_eq!(5700, discounted_capacity(nonzero(6000)).get());
        assert_eq!(95, discounted_capacity(nonzero(100)).get());
        assert_eq!(19, discounted_capacity(nonzero(20)).get());
    }

    #[test]
    fn a_capacity_of_one_stays_one() {
        assert_eq!(1, discounted_capacity(nonzero(1)).get());
    }

    #[test]
    #[should_panic(expected = "a rate limit window is not zero")]
    fn a_zero_window_is_a_bug() {
        validate_window(Duration::ZERO);
    }

    #[test]
    #[should_panic(expected = "a rate limit window is shorter than u64::MAX nanoseconds")]
    fn an_absurdly_long_window_is_a_bug() {
        validate_window(Duration::new(u64::MAX, 0));
    }

    #[test]
    fn the_contract_works_through_a_generic_call() {
        fn acquires<L: RateLimiter>(limiter: &L) {
            assert!(limiter.try_acquire(nonzero(1)).is_ok());
        }
        let minute = Duration::from_secs(60);
        acquires(&FixedWindow::new(nonzero(100), minute));
        acquires(&SlidingWindow::new(nonzero(100), minute));
    }
}
