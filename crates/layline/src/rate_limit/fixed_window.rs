//! A limiter whose allowance resets on fixed absolute boundaries.

use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::time::Instant;

use super::{
    RateLimiter, RequestWeight, assert_weight_within_capacity, discounted_capacity, validate_window,
};

/// Allows at most `capacity` weight per window, resetting on absolute window boundaries.
///
/// A venue that counts in fixed windows usually starts them on absolute boundaries, such as the
/// minute, and this limiter starts them on the same grid. A window that began when the process did
/// would be misaligned: a burst at the end of one of our windows and another at the start of the
/// next would spend twice the capacity inside a single window of the venue's. The first boundary is
/// read from the wall clock once, in `new`; every later boundary is reached with the monotonic
/// clock, so a later clock correction cannot move the grid.
pub struct FixedWindow {
    /// The allowed capacity, after the safety margin, in the unit of a request weight.
    capacity: RequestWeight,
    window: Duration,
    // One host's bucket is consulted by the HTTP server's multi-threaded runtime (instrument
    // rules and kline history requests) and by that exchange's worker thread (depth snapshots) at
    // the same time. A
    // reservation checks `used` and the window's end before it updates both, so the state cannot be
    // two independent atomics; the lock is held for a few integer operations, far below the cost of
    // the request it guards.
    state: Mutex<State>,
}

struct State {
    /// The weight reserved in the window that ends at `next_reset`; zero when the window is
    /// untouched, which is why this is not a `RequestWeight`.
    used: u32,
    /// The end of the current window, on the absolute grid.
    next_reset: Instant,
}

impl FixedWindow {
    /// `capacity` is the number the venue documents; the limiter keeps
    /// [`CAPACITY_SAFETY_PERCENT`](super::CAPACITY_SAFETY_PERCENT) of it.
    pub fn new(capacity: RequestWeight, window: Duration) -> Self {
        validate_window(window);
        let elapsed_since_epoch = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("the system clock is after the Unix epoch");
        let until_next = offset_to_next_boundary(elapsed_since_epoch, window);
        Self::with_next_reset(capacity, window, Instant::now() + until_next)
    }

    /// Builds a limiter whose current window ends at `next_reset`. `window` must be valid.
    fn with_next_reset(capacity: RequestWeight, window: Duration, next_reset: Instant) -> Self {
        Self {
            capacity: discounted_capacity(capacity),
            window,
            state: Mutex::new(State {
                used: 0,
                next_reset,
            }),
        }
    }

    /// Reserves `weight` at `now`; the tests call this with explicit instants so that no window
    /// boundary depends on when a test ran.
    fn acquire_at(&self, now: Instant, weight: RequestWeight) -> Result<(), Instant> {
        assert_weight_within_capacity(weight, self.capacity);
        let mut state = self.lock();
        if now >= state.next_reset {
            state.next_reset = next_boundary(now, state.next_reset, self.window);
            state.used = 0;
        }
        let used = u64::from(state.used) + u64::from(weight.get());
        if used <= u64::from(self.capacity.get()) {
            state.used = u32::try_from(used).expect("a used capacity does not exceed the capacity");
            Ok(())
        } else {
            Err(state.next_reset)
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .expect("the rate limiter mutex is not poisoned")
    }
}

impl RateLimiter for FixedWindow {
    fn try_acquire(&self, weight: RequestWeight) -> Result<(), Instant> {
        self.acquire_at(Instant::now(), weight)
    }
}

/// How long after `elapsed_since_epoch` the next absolute boundary of `window` falls.
///
/// An instant exactly on a boundary starts the current window, so it returns one whole window.
fn offset_to_next_boundary(elapsed_since_epoch: Duration, window: Duration) -> Duration {
    let window_nanoseconds = window.as_nanos();
    let remainder = elapsed_since_epoch.as_nanos() % window_nanoseconds;
    // `validate_window` keeps the window below `u64::MAX` nanoseconds, so the difference fits.
    Duration::from_nanos((window_nanoseconds - remainder) as u64)
}

/// The end of the window that follows the one ending at `next_reset`, which can be many windows in
/// the past when the limiter has not been asked for a while.
fn next_boundary(now: Instant, next_reset: Instant, window: Duration) -> Instant {
    let late = now.saturating_duration_since(next_reset).as_nanos();
    let window_nanoseconds = window.as_nanos();
    let remainder = late % window_nanoseconds;
    now + Duration::from_nanos((window_nanoseconds - remainder) as u64)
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

    /// A limiter whose first window ends exactly one minute after `start`.
    fn limiter(start: Instant) -> FixedWindow {
        FixedWindow::with_next_reset(nonzero(DOCUMENTED_CAPACITY), MINUTE, start + MINUTE)
    }

    #[test]
    fn the_reset_instant_starts_a_fresh_window() {
        let start = Instant::now();
        let window = limiter(start);
        assert!(
            window
                .acquire_at(start, nonzero(ALLOWED_CAPACITY - 1))
                .is_ok()
        );
        assert!(window.acquire_at(start, nonzero(1)).is_ok());
        assert_eq!(Err(start + MINUTE), window.acquire_at(start, nonzero(1)));

        assert!(
            window
                .acquire_at(start + MINUTE, nonzero(ALLOWED_CAPACITY - 1))
                .is_ok()
        );
        assert!(window.acquire_at(start + MINUTE, nonzero(1)).is_ok());
        assert_eq!(
            Err(start + MINUTE * 2),
            window.acquire_at(start + MINUTE, nonzero(1))
        );
    }

    #[test]
    fn an_idle_limiter_jumps_to_the_boundary_after_now() {
        let start = Instant::now();
        let window = limiter(start);
        assert!(
            window
                .acquire_at(start, nonzero(ALLOWED_CAPACITY - 1))
                .is_ok()
        );

        // Two windows and twenty seconds after the first boundary: the next one is forty seconds
        // away, not the one that already passed.
        let late = start + Duration::from_secs(200);
        assert!(
            window
                .acquire_at(late, nonzero(ALLOWED_CAPACITY - 1))
                .is_ok()
        );
        assert!(window.acquire_at(late, nonzero(1)).is_ok());
        assert_eq!(
            Err(start + Duration::from_secs(240)),
            window.acquire_at(late, nonzero(1))
        );
    }

    #[test]
    fn a_new_window_ends_within_one_window() {
        let window = FixedWindow::new(nonzero(DOCUMENTED_CAPACITY), MINUTE);
        let remaining = window.lock().next_reset.duration_since(Instant::now());
        assert!(!remaining.is_zero());
        assert!(remaining <= MINUTE, "{remaining:?} is longer than a window");
    }

    #[test]
    fn the_window_starts_on_the_next_absolute_boundary() {
        assert_eq!(MINUTE, offset_to_next_boundary(Duration::ZERO, MINUTE));
        assert_eq!(
            MINUTE - Duration::from_nanos(1),
            offset_to_next_boundary(Duration::from_nanos(1), MINUTE)
        );
        assert_eq!(
            Duration::from_secs(30),
            offset_to_next_boundary(Duration::from_secs(30), MINUTE)
        );
        assert_eq!(
            Duration::from_secs(30),
            offset_to_next_boundary(Duration::from_secs(90), MINUTE)
        );
        assert_eq!(
            Duration::from_millis(250),
            offset_to_next_boundary(Duration::from_millis(1250), Duration::from_millis(500))
        );
    }

    #[test]
    fn a_request_equal_to_capacity_is_allowed_including_capacity_one() {
        let start = Instant::now();
        let window = FixedWindow::with_next_reset(nonzero(1), MINUTE, start + MINUTE);
        assert!(window.acquire_at(start, nonzero(1)).is_ok());
        assert_eq!(Err(start + MINUTE), window.acquire_at(start, nonzero(1)));
        assert!(window.acquire_at(start + MINUTE, nonzero(1)).is_ok());
    }

    #[test]
    #[should_panic(expected = "a request weight must not exceed the window capacity")]
    fn a_request_exceeding_the_window_capacity_is_a_bug() {
        let start = Instant::now();
        let window = limiter(start);
        let _ = window.acquire_at(start, nonzero(ALLOWED_CAPACITY + 1));
    }

    #[test]
    #[should_panic(expected = "a rate limit window is not zero")]
    fn a_zero_window_is_a_bug() {
        FixedWindow::new(nonzero(DOCUMENTED_CAPACITY), Duration::ZERO);
    }
}
