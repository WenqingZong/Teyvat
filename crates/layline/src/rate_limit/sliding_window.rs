//! A limiter that looks back one whole window from the moment of the request.

use std::collections::VecDeque;
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use tokio::time::Instant;

use super::{
    RateLimiter, RequestWeight, assert_weight_within_capacity, discounted_capacity, validate_window,
};

/// Allows at most `capacity` weight in any window of `window` length, however the windows align.
///
/// This is the safe model when the venue's own boundaries are unknown or are not absolute: a bound
/// on every sliding window implies the bound on every fixed window of the same length. It pays for
/// that with one entry per granted request inside the window.
pub struct SlidingWindow {
    /// The allowed capacity, after the safety margin, in the unit of a request weight.
    capacity: RequestWeight,
    window: Duration,
    // The state is a collection of reservations, so one host's bucket needs a lock whatever the
    // fixed-window limiter does; see the same note on `FixedWindow`.
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// The requests inside the window, oldest first.
    granted: VecDeque<(Instant, RequestWeight)>,
    /// The sum of the weights in `granted`; zero when the window is empty, which is why this is not
    /// a `RequestWeight`.
    used: u32,
}

impl SlidingWindow {
    /// `capacity` is the number the venue documents; the limiter keeps
    /// [`CAPACITY_SAFETY_PERCENT`](super::CAPACITY_SAFETY_PERCENT) of it.
    pub fn new(capacity: RequestWeight, window: Duration) -> Self {
        validate_window(window);
        Self {
            capacity: discounted_capacity(capacity),
            window,
            state: Mutex::new(State::default()),
        }
    }

    /// Reserves `weight` at `now`; the tests call this with explicit instants so that no window
    /// boundary depends on when a test ran.
    fn acquire_at(&self, now: Instant, weight: RequestWeight) -> Result<(), Instant> {
        assert_weight_within_capacity(weight, self.capacity);
        let mut state = self.lock();
        state.forget_expired(now, self.window);
        let used = u64::from(state.used) + u64::from(weight.get());
        if used <= u64::from(self.capacity.get()) {
            state.used = u32::try_from(used).expect("a used capacity does not exceed the capacity");
            state.granted.push_back((now, weight));
            return Ok(());
        }
        // The requests expire in the same order they were granted, so the one that completes the
        // weight we need is the instant the request would fit again.
        let needed = used - u64::from(self.capacity.get());
        let mut expiring = 0;
        for (granted_at, granted_weight) in &state.granted {
            expiring += u64::from(granted_weight.get());
            if expiring >= needed {
                return Err(*granted_at + self.window);
            }
        }
        unreachable!("a request weight within the capacity leaves enough weight in the window")
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .expect("the rate limiter mutex is not poisoned")
    }
}

impl State {
    /// Drops the requests that have left the window; a request granted exactly one window ago no
    /// longer counts.
    fn forget_expired(&mut self, now: Instant, window: Duration) {
        while let Some((granted_at, granted_weight)) = self.granted.front().copied() {
            if now.saturating_duration_since(granted_at) < window {
                break;
            }
            self.granted.pop_front();
            self.used -= granted_weight.get();
        }
    }
}

impl RateLimiter for SlidingWindow {
    fn try_acquire(&self, weight: RequestWeight) -> Result<(), Instant> {
        self.acquire_at(Instant::now(), weight)
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;
    use std::time::Duration;

    use tokio::time::Instant;

    use super::*;

    const MINUTE: Duration = Duration::from_secs(60);
    const DOCUMENTED_CAPACITY: u32 = 100;
    /// `DOCUMENTED_CAPACITY` after the safety margin.
    const ALLOWED_CAPACITY: u32 = 95;

    fn nonzero(value: u32) -> RequestWeight {
        NonZeroU32::new(value).expect("the test value is not zero")
    }

    fn limiter() -> SlidingWindow {
        SlidingWindow::new(nonzero(DOCUMENTED_CAPACITY), MINUTE)
    }

    #[test]
    fn the_whole_capacity_is_allowed_then_the_window_is_reported() {
        let start = Instant::now();
        let window = limiter();
        assert!(
            window
                .acquire_at(start, nonzero(ALLOWED_CAPACITY - 1))
                .is_ok()
        );
        assert!(window.acquire_at(start, nonzero(1)).is_ok());
        assert_eq!(Err(start + MINUTE), window.acquire_at(start, nonzero(1)));
    }

    #[test]
    fn a_request_leaves_the_window_exactly_at_the_boundary() {
        let start = Instant::now();
        let window = limiter();
        assert!(window.acquire_at(start, nonzero(1)).is_ok());

        let almost_expired = start + MINUTE - Duration::from_nanos(1);
        assert!(
            window
                .acquire_at(almost_expired, nonzero(ALLOWED_CAPACITY - 1))
                .is_ok()
        );
        assert_eq!(
            Err(start + MINUTE),
            window.acquire_at(almost_expired, nonzero(1))
        );

        // At the boundary the first request has left the window and its weight is available.
        assert!(window.acquire_at(start + MINUTE, nonzero(1)).is_ok());
        // The request granted just before the boundary is the next one to expire.
        assert_eq!(
            Err(start + MINUTE * 2 - Duration::from_nanos(1)),
            window.acquire_at(start + MINUTE, nonzero(1))
        );
    }

    #[test]
    fn the_earliest_instant_frees_exactly_enough_weight() {
        let start = Instant::now();
        let window = limiter();
        assert!(window.acquire_at(start, nonzero(50)).is_ok());
        assert!(
            window
                .acquire_at(start + Duration::from_secs(30), nonzero(45))
                .is_ok()
        );
        // Only the first request leaves the window at the minute.
        assert_eq!(
            Err(start + MINUTE),
            window.acquire_at(start + Duration::from_secs(31), nonzero(1))
        );

        assert!(window.acquire_at(start + MINUTE, nonzero(50)).is_ok());
        // The request granted at thirty seconds is the next one to expire.
        assert_eq!(
            Err(start + Duration::from_secs(90)),
            window.acquire_at(start + MINUTE, nonzero(1))
        );
    }

    #[test]
    fn a_long_idle_forgets_every_expired_request() {
        let start = Instant::now();
        let window = limiter();
        assert!(window.acquire_at(start, nonzero(50)).is_ok());
        assert!(
            window
                .acquire_at(start + Duration::from_secs(30), nonzero(45))
                .is_ok()
        );

        let late = start + Duration::from_secs(100);
        assert!(
            window
                .acquire_at(late, nonzero(ALLOWED_CAPACITY - 1))
                .is_ok()
        );
        assert!(window.acquire_at(late, nonzero(1)).is_ok());
        assert_eq!(Err(late + MINUTE), window.acquire_at(late, nonzero(1)));
    }

    #[test]
    fn a_request_equal_to_capacity_is_allowed_including_capacity_one() {
        let start = Instant::now();
        let window = SlidingWindow::new(nonzero(1), MINUTE);
        assert!(window.acquire_at(start, nonzero(1)).is_ok());
        assert_eq!(Err(start + MINUTE), window.acquire_at(start, nonzero(1)));
        assert!(window.acquire_at(start + MINUTE, nonzero(1)).is_ok());
    }

    #[test]
    #[should_panic(expected = "a request weight must not exceed the window capacity")]
    fn a_request_exceeding_the_window_capacity_is_a_bug() {
        let start = Instant::now();
        let window = limiter();
        let _ = window.acquire_at(start, nonzero(ALLOWED_CAPACITY + 1));
    }

    #[test]
    #[should_panic(expected = "a rate limit window is not zero")]
    fn a_zero_window_is_a_bug() {
        SlidingWindow::new(nonzero(DOCUMENTED_CAPACITY), Duration::ZERO);
    }
}
