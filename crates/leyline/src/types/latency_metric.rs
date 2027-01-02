use std::num::NonZeroU64;

/// Provider-side timestamps; `exchange_time_nanoseconds` stays outside because the venue supplies it.
///
/// Every internal phase timestamp is taken from `CLOCK_MONOTONIC` so NTP steps can never make
/// internal spans negative or crash the provider. `kernel_receive_wall_time_nanoseconds` is the
/// sole `CLOCK_REALTIME` value, preserved only to compare against the venue's Unix-epoch
/// `exchange_time_nanoseconds` for observed network latency.
#[repr(C)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LatencyMetric {
    /// Wall-clock (`CLOCK_REALTIME`) software receive timestamp from `SO_TIMESTAMPING` (`ts[0]`),
    /// taken on the last packet of the `recvmsg` read that delivered this message. Used only for
    /// observed `network` latency against `exchange_time_nanoseconds`.
    pub kernel_receive_wall_time_nanoseconds: NonZeroU64,
    /// Monotonic (`CLOCK_MONOTONIC`) kernel receive time, anchored at `recvmsg` return as
    /// `user_space_receive_time_nanoseconds - (user_space_wall - kernel_receive_wall)`.
    pub kernel_receive_time_nanoseconds: NonZeroU64,
    /// Monotonic time when `recvmsg` returned the bytes to userspace, before TLS/WebSocket decode.
    pub user_space_receive_time_nanoseconds: NonZeroU64,
    /// Monotonic time when decoding could begin for this message: the later of the socket read
    /// return and the start of the WebSocket receive call that returned it.
    pub decode_start_time_nanoseconds: NonZeroU64,
    /// Monotonic time when the TLS/WebSocket layer returned the decoded message.
    pub tls_decoded_time_nanoseconds: NonZeroU64,
    /// Monotonic time when the venue payload had been parsed into this message.
    pub parsed_time_nanoseconds: NonZeroU64,
    /// Monotonic time when the writer began publishing to the shared-memory ring.
    pub write_time_nanoseconds: NonZeroU64,
}

impl LatencyMetric {
    /// A message that carries no measured provider phases, such as a test fixture. Every timestamp,
    /// including the wall-clock receive time, starts at `timestamp_nanoseconds`. Real data with
    /// separate wall-clock and monotonic readings uses [`Self::new_with_wall_time`].
    pub fn new(timestamp_nanoseconds: NonZeroU64) -> Self {
        Self {
            kernel_receive_wall_time_nanoseconds: timestamp_nanoseconds,
            kernel_receive_time_nanoseconds: timestamp_nanoseconds,
            user_space_receive_time_nanoseconds: timestamp_nanoseconds,
            decode_start_time_nanoseconds: timestamp_nanoseconds,
            tls_decoded_time_nanoseconds: timestamp_nanoseconds,
            parsed_time_nanoseconds: timestamp_nanoseconds,
            write_time_nanoseconds: timestamp_nanoseconds,
        }
    }

    /// A message that carries no measured provider phases whose wall-clock and monotonic receive
    /// times are known separately, such as synthetic data, REST history or a test fixture.
    pub fn new_with_wall_time(
        wall_time_nanoseconds: NonZeroU64,
        timestamp_nanoseconds: NonZeroU64,
    ) -> Self {
        Self {
            kernel_receive_wall_time_nanoseconds: wall_time_nanoseconds,
            ..Self::new(timestamp_nanoseconds)
        }
    }

    pub fn record_user_space_receive(&mut self, user_space_receive_time_nanoseconds: NonZeroU64) {
        self.user_space_receive_time_nanoseconds = user_space_receive_time_nanoseconds;
    }

    pub fn record_decode_start(&mut self, decode_start_time_nanoseconds: NonZeroU64) {
        self.decode_start_time_nanoseconds = decode_start_time_nanoseconds;
    }

    pub fn record_tls_decoded(&mut self, tls_decoded_time_nanoseconds: NonZeroU64) {
        self.tls_decoded_time_nanoseconds = tls_decoded_time_nanoseconds;
    }

    pub fn record_parsed(&mut self, parsed_time_nanoseconds: NonZeroU64) {
        self.parsed_time_nanoseconds = parsed_time_nanoseconds;
    }

    pub fn record_write(&mut self, write_time_nanoseconds: NonZeroU64) {
        self.write_time_nanoseconds = write_time_nanoseconds;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn time(nanoseconds: u64) -> NonZeroU64 {
        NonZeroU64::new(nanoseconds).expect("test times are non-zero")
    }

    #[test]
    fn new_initializes_every_phase_to_the_given_time() {
        let metric = LatencyMetric::new(time(1_000));
        assert_eq!(metric.kernel_receive_wall_time_nanoseconds, time(1_000));
        assert_eq!(metric.kernel_receive_time_nanoseconds, time(1_000));
        assert_eq!(metric.user_space_receive_time_nanoseconds, time(1_000));
        assert_eq!(metric.decode_start_time_nanoseconds, time(1_000));
        assert_eq!(metric.tls_decoded_time_nanoseconds, time(1_000));
        assert_eq!(metric.parsed_time_nanoseconds, time(1_000));
        assert_eq!(metric.write_time_nanoseconds, time(1_000));
    }

    #[test]
    fn new_with_wall_time_keeps_the_wall_clock_separate_from_the_monotonic_phases() {
        let metric = LatencyMetric::new_with_wall_time(time(1_000), time(2_000));
        assert_eq!(metric.kernel_receive_wall_time_nanoseconds, time(1_000));
        assert_eq!(metric.kernel_receive_time_nanoseconds, time(2_000));
        assert_eq!(metric.user_space_receive_time_nanoseconds, time(2_000));
        assert_eq!(metric.decode_start_time_nanoseconds, time(2_000));
        assert_eq!(metric.tls_decoded_time_nanoseconds, time(2_000));
        assert_eq!(metric.parsed_time_nanoseconds, time(2_000));
        assert_eq!(metric.write_time_nanoseconds, time(2_000));
    }

    #[test]
    fn records_each_phase_in_order() {
        let mut metric = LatencyMetric::new(time(1_000));
        metric.record_user_space_receive(time(2_000));
        metric.record_decode_start(time(3_000));
        metric.record_tls_decoded(time(4_000));
        metric.record_parsed(time(5_000));
        metric.record_write(time(6_000));
        assert_eq!(metric.kernel_receive_time_nanoseconds, time(1_000));
        assert_eq!(metric.user_space_receive_time_nanoseconds, time(2_000));
        assert_eq!(metric.decode_start_time_nanoseconds, time(3_000));
        assert_eq!(metric.tls_decoded_time_nanoseconds, time(4_000));
        assert_eq!(metric.parsed_time_nanoseconds, time(5_000));
        assert_eq!(metric.write_time_nanoseconds, time(6_000));
    }

    #[test]
    fn backwards_timestamps_do_not_panic() {
        let mut metric = LatencyMetric::new(time(5_000));
        metric.record_user_space_receive(time(4_000));
        metric.record_decode_start(time(3_000));
        metric.record_tls_decoded(time(2_000));
        metric.record_parsed(time(1_500));
        metric.record_write(time(1_000));
        assert_eq!(metric.write_time_nanoseconds, time(1_000));
    }
}
