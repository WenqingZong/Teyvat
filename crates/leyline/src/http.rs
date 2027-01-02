//! Constants shared by every HTTP client in the system.

use std::time::Duration;

/// The timeout for one HTTP request to a service or an exchange.
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
/// The first delay after a failed HTTP request.
pub const INITIAL_RETRY_DELAY: Duration = Duration::from_millis(100);
/// The longest delay exponential backoff reaches for HTTP retries.
pub const MAX_RETRY_DELAY: Duration = Duration::from_secs(5);
