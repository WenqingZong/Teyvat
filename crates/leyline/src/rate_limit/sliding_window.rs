//! A limiter that looks back one whole window from the moment of the request.

use std::collections::VecDeque;
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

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
    /// `capacity` is the number the venue documents; the limiter keeps 95% of it as a safety
    /// margin.
    pub fn new(capacity: RequestWeight, window: Duration) -> Self {
        validate_window(window);
        Self {
            capacity: discounted_capacity(capacity),
            window,
            state: Mutex::new(State::default()),
        }
    }

    /// The effective per-window capacity after applying the safety margin.
    pub fn capacity(&self) -> RequestWeight {
        self.capacity
    }

    /// Checks whether `weight` fits at `now` without reserving it, using exclusive access to skip
    /// mutex locking. Returns the earliest `Instant` at which it fits when over capacity.
    pub fn check_at(&mut self, now: Instant, weight: RequestWeight) -> Result<(), Instant> {
        assert_weight_within_capacity(weight, self.capacity);
        let capacity = self.capacity;
        let window = self.window;
        self.state_mut().check(now, weight, capacity, window)
    }

    /// Reserves `weight` at `now` using exclusive access to skip mutex locking, or reports the
    /// earliest `Instant` at which the same request fits.
    pub fn try_acquire_mut_at(
        &mut self,
        now: Instant,
        weight: RequestWeight,
    ) -> Result<(), Instant> {
        assert_weight_within_capacity(weight, self.capacity);
        let capacity = self.capacity;
        let window = self.window;
        self.state_mut().acquire(now, weight, capacity, window)
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .expect("the rate limiter mutex is not poisoned")
    }

    fn state_mut(&mut self) -> &mut State {
        self.state
            .get_mut()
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

    fn check(
        &mut self,
        now: Instant,
        weight: RequestWeight,
        capacity: RequestWeight,
        window: Duration,
    ) -> Result<(), Instant> {
        self.forget_expired(now, window);
        let used = u64::from(self.used) + u64::from(weight.get());
        if used <= u64::from(capacity.get()) {
            return Ok(());
        }
        // The requests expire in the same order they were granted, so the one that completes the
        // weight we need is the instant the request would fit again.
        let needed = used - u64::from(capacity.get());
        let mut expiring = 0;
        for (granted_at, granted_weight) in &self.granted {
            expiring += u64::from(granted_weight.get());
            if expiring >= needed {
                return Err(*granted_at + window);
            }
        }
        unreachable!("a request weight within the capacity leaves enough weight in the window")
    }

    fn acquire(
        &mut self,
        now: Instant,
        weight: RequestWeight,
        capacity: RequestWeight,
        window: Duration,
    ) -> Result<(), Instant> {
        self.check(now, weight, capacity, window)?;
        self.used = self
            .used
            .checked_add(weight.get())
            .expect("a used capacity does not exceed the capacity");
        self.granted.push_back((now, weight));
        Ok(())
    }
}

impl RateLimiter for SlidingWindow {
    fn try_acquire_at(&self, now: Instant, weight: RequestWeight) -> Result<(), Instant> {
        assert_weight_within_capacity(weight, self.capacity);
        self.lock().acquire(now, weight, self.capacity, self.window)
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;
    use std::time::{Duration, Instant};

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
        assert_eq!(nonzero(ALLOWED_CAPACITY), window.capacity());
        assert!(
            window
                .try_acquire_at(start, nonzero(ALLOWED_CAPACITY - 1))
                .is_ok()
        );
        assert!(window.try_acquire_at(start, nonzero(1)).is_ok());
        assert_eq!(
            Err(start + MINUTE),
            window.try_acquire_at(start, nonzero(1))
        );
    }

    #[test]
    fn check_at_does_not_consume_and_exclusive_acquire_updates_state() {
        let start = Instant::now();
        let mut window = limiter();
        assert_eq!(Ok(()), window.check_at(start, nonzero(ALLOWED_CAPACITY)));
        assert_eq!(
            Ok(()),
            window.try_acquire_mut_at(start, nonzero(ALLOWED_CAPACITY))
        );
        assert_eq!(Err(start + MINUTE), window.check_at(start, nonzero(1)));
        assert_eq!(
            Err(start + MINUTE),
            window.try_acquire_mut_at(start, nonzero(1))
        );
        assert_eq!(Ok(()), window.check_at(start + MINUTE, nonzero(1)));
        assert_eq!(
            Ok(()),
            window.try_acquire_mut_at(start + MINUTE, nonzero(ALLOWED_CAPACITY))
        );
    }

    #[test]
    fn a_request_leaves_the_window_exactly_at_the_boundary() {
        let start = Instant::now();
        let window = limiter();
        assert!(window.try_acquire_at(start, nonzero(1)).is_ok());

        let almost_expired = start + MINUTE - Duration::from_nanos(1);
        assert!(
            window
                .try_acquire_at(almost_expired, nonzero(ALLOWED_CAPACITY - 1))
                .is_ok()
        );
        assert_eq!(
            Err(start + MINUTE),
            window.try_acquire_at(almost_expired, nonzero(1))
        );

        // At the boundary the first request has left the window and its weight is available.
        assert!(window.try_acquire_at(start + MINUTE, nonzero(1)).is_ok());
        // The request granted just before the boundary is the next one to expire.
        assert_eq!(
            Err(start + MINUTE * 2 - Duration::from_nanos(1)),
            window.try_acquire_at(start + MINUTE, nonzero(1))
        );
    }

    #[test]
    fn the_earliest_instant_frees_exactly_enough_weight() {
        let start = Instant::now();
        let window = limiter();
        assert!(window.try_acquire_at(start, nonzero(50)).is_ok());
        assert!(
            window
                .try_acquire_at(start + Duration::from_secs(30), nonzero(45))
                .is_ok()
        );
        // Only the first request leaves the window at the minute.
        assert_eq!(
            Err(start + MINUTE),
            window.try_acquire_at(start + Duration::from_secs(31), nonzero(1))
        );

        assert!(window.try_acquire_at(start + MINUTE, nonzero(50)).is_ok());
        // The request granted at thirty seconds is the next one to expire.
        assert_eq!(
            Err(start + Duration::from_secs(90)),
            window.try_acquire_at(start + MINUTE, nonzero(1))
        );
    }

    #[test]
    fn a_long_idle_forgets_every_expired_request() {
        let start = Instant::now();
        let window = limiter();
        assert!(window.try_acquire_at(start, nonzero(50)).is_ok());
        assert!(
            window
                .try_acquire_at(start + Duration::from_secs(30), nonzero(45))
                .is_ok()
        );

        let late = start + Duration::from_secs(100);
        assert!(
            window
                .try_acquire_at(late, nonzero(ALLOWED_CAPACITY - 1))
                .is_ok()
        );
        assert!(window.try_acquire_at(late, nonzero(1)).is_ok());
        assert_eq!(Err(late + MINUTE), window.try_acquire_at(late, nonzero(1)));
    }

    #[test]
    fn a_request_equal_to_capacity_is_allowed_including_capacity_one() {
        let start = Instant::now();
        let window = SlidingWindow::new(nonzero(1), MINUTE);
        assert!(window.try_acquire_at(start, nonzero(1)).is_ok());
        assert_eq!(
            Err(start + MINUTE),
            window.try_acquire_at(start, nonzero(1))
        );
        assert!(window.try_acquire_at(start + MINUTE, nonzero(1)).is_ok());
    }

    #[test]
    #[should_panic(expected = "a request weight must not exceed the window capacity")]
    fn a_request_exceeding_the_window_capacity_is_a_bug() {
        let start = Instant::now();
        let window = limiter();
        let _ = window.try_acquire_at(start, nonzero(ALLOWED_CAPACITY + 1));
    }

    #[test]
    #[should_panic(expected = "a rate limit window is not zero")]
    fn a_zero_window_is_a_bug() {
        SlidingWindow::new(nonzero(DOCUMENTED_CAPACITY), Duration::ZERO);
    }
}
