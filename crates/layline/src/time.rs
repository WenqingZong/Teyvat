//! Wall-clock readings and venue timestamp unit conversions shared by every service. Hot paths take
//! `get_current_timestamp_nanoseconds`, a plain integer; nothing on them formats dates.

use std::num::NonZeroU64;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use chrono::Utc;

pub const MILLISECONDS_PER_SECOND: u64 = 1_000;
pub const NANOSECONDS_PER_MICROSECOND: u64 = 1_000;
pub const NANOSECONDS_PER_MILLISECOND: u64 = 1_000_000;
pub const NANOSECONDS_PER_SECOND: u64 = 1_000_000_000;
pub const SECONDS_PER_MINUTE: u64 = 60;

/// UTC, e.g. `2026-10-15 13:30:05.123 UTC`. Only humans read it, through `GET /info`.
const SERVER_TIME_FORMAT: &str = "%Y-%m-%d %H:%M:%S%.3f UTC";

pub fn since_unix_epoch() -> Duration {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock is set after 1970")
}

pub fn get_current_timestamp_nanoseconds() -> NonZeroU64 {
    NonZeroU64::new(since_unix_epoch().as_nanos() as u64).expect("Failed to convert timestamp")
}

/// Wall-clock source, so tests can pin timestamps. Timers use tokio time, which tests pause instead.
pub trait Clock {
    fn now(&self) -> NonZeroU64;
}

#[derive(Clone, Copy, Debug, Default)]
pub struct RealClock;

impl Clock for RealClock {
    fn now(&self) -> NonZeroU64 {
        get_current_timestamp_nanoseconds()
    }
}

// TODO: give each unit (milliseconds, microseconds, nanoseconds) its own timestamp type, so the type
// system rejects mixing units; until then every raw timestamp carries its unit in its name.

/// Panics on zero or overflow: a real timestamp is neither, so either means a bug to fix at once.
pub fn milliseconds_to_nanoseconds(milliseconds: u64) -> NonZeroU64 {
    milliseconds
        .checked_mul(NANOSECONDS_PER_MILLISECOND)
        .and_then(NonZeroU64::new)
        .expect("a millisecond timestamp is positive and fits u64 in nanoseconds")
}

/// Panics on zero or overflow: a real timestamp is neither, so either means a bug to fix at once.
pub fn microseconds_to_nanoseconds(microseconds: u64) -> NonZeroU64 {
    microseconds
        .checked_mul(NANOSECONDS_PER_MICROSECOND)
        .and_then(NonZeroU64::new)
        .expect("a microsecond timestamp is positive and fits u64 in nanoseconds")
}

/// The current time for `GET /info`, in `SERVER_TIME_FORMAT`.
pub fn server_time() -> String {
    Utc::now().format(SERVER_TIME_FORMAT).to_string()
}

#[cfg(test)]
mod tests {
    use chrono::{NaiveDateTime, TimeDelta};

    use super::*;

    /// Generous bound between formatting the time and checking it.
    const MAX_SERVER_TIME_DRIFT: TimeDelta = TimeDelta::seconds(5);
    const MILLISECOND_DIGITS: usize = 3;
    /// The literal tail of `SERVER_TIME_FORMAT`.
    const UTC_SUFFIX: &str = " UTC";

    #[test]
    fn readings_agree() {
        let before = since_unix_epoch();
        let nanoseconds = get_current_timestamp_nanoseconds().get();
        let after = since_unix_epoch();
        assert!(before.as_nanos() as u64 <= nanoseconds);
        assert!(nanoseconds <= after.as_nanos() as u64);
    }

    #[test]
    fn real_clock_moves_forward() {
        let first_nanoseconds = RealClock.now();
        assert!(RealClock.now() >= first_nanoseconds);
    }

    #[test]
    fn server_time_is_utc_in_milliseconds() {
        let formatted = server_time();
        let time = formatted
            .strip_suffix(UTC_SUFFIX)
            .expect("server time ends with UTC");
        let (_, milliseconds) = time.rsplit_once('.').expect("server time has a fraction");
        assert_eq!(milliseconds.len(), MILLISECOND_DIGITS);
        let server_time = NaiveDateTime::parse_from_str(&formatted, SERVER_TIME_FORMAT)
            .expect("server time parses")
            .and_utc();
        let drift = (Utc::now() - server_time).abs();
        assert!(
            drift < MAX_SERVER_TIME_DRIFT,
            "server time is {drift:?} off UTC"
        );
    }

    #[test]
    fn conversions_scale() {
        assert_eq!(
            1_792_881_786_559_000_000,
            milliseconds_to_nanoseconds(1_792_881_786_559).get()
        );
        assert_eq!(
            1_792_881_786_559_123_000,
            microseconds_to_nanoseconds(1_792_881_786_559_123).get()
        );
    }

    #[test]
    #[should_panic(expected = "a millisecond timestamp is positive")]
    fn zero_milliseconds_fail_fast() {
        milliseconds_to_nanoseconds(0);
    }

    #[test]
    #[should_panic(expected = "a millisecond timestamp is positive")]
    fn overflowing_milliseconds_fail_fast() {
        milliseconds_to_nanoseconds(u64::MAX);
    }

    #[test]
    #[should_panic(expected = "a microsecond timestamp is positive")]
    fn zero_microseconds_fail_fast() {
        microseconds_to_nanoseconds(0);
    }

    #[test]
    #[should_panic(expected = "a microsecond timestamp is positive")]
    fn overflowing_microseconds_fail_fast() {
        microseconds_to_nanoseconds(u64::MAX);
    }
}
