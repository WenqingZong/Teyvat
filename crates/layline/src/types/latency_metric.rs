use std::num::NonZeroU64;

use rkyv::{Archive, Deserialize, Serialize};

/// Provider-side timestamps; `exchange_time_nanoseconds` stays outside because the venue supplies it.
#[derive(Archive, Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct LatencyMetric {
    /// When the Linux kernel received the last packet of the socket read that delivered this message.
    /// This is the software receive timestamp of `SO_TIMESTAMPING`, so it is taken before the worker
    /// is scheduled to read the socket, before TLS decryption and before WebSocket decoding.
    pub kernel_receive_time_nanoseconds: NonZeroU64,
    /// When that socket read returned the bytes to the provider's userspace, after the worker was
    /// scheduled and the kernel copied the bytes, before TLS decryption and WebSocket decoding.
    pub user_space_receive_time_nanoseconds: NonZeroU64,
    /// When decoding could begin for this message: the later of the socket read return and the start
    /// of the WebSocket receive call that returned it. It splits the time after the socket read into
    /// waiting behind earlier messages and decoding.
    pub decode_start_time_nanoseconds: NonZeroU64,
    /// When the TLS/WebSocket layer returned the decoded message, before the venue payload was parsed.
    pub tls_decoded_time_nanoseconds: NonZeroU64,
    /// When the venue payload had been parsed into this message.
    pub parsed_time_nanoseconds: NonZeroU64,
    /// When the writer began publishing, before serialization.
    pub write_time_nanoseconds: NonZeroU64,
}

impl LatencyMetric {
    /// A message that carries no measured provider phases, such as a REST backfill, synthetic data
    /// or a test fixture. Every timestamp starts at the kernel receive time; the writer overwrites
    /// the write time.
    pub fn new(kernel_receive_time_nanoseconds: NonZeroU64) -> Self {
        Self {
            kernel_receive_time_nanoseconds,
            user_space_receive_time_nanoseconds: kernel_receive_time_nanoseconds,
            decode_start_time_nanoseconds: kernel_receive_time_nanoseconds,
            tls_decoded_time_nanoseconds: kernel_receive_time_nanoseconds,
            parsed_time_nanoseconds: kernel_receive_time_nanoseconds,
            write_time_nanoseconds: kernel_receive_time_nanoseconds,
        }
    }

    /// Records when the provider's socket read returned the message's bytes to userspace.
    /// Panics if that time precedes the kernel receive time.
    pub fn record_user_space_receive(&mut self, user_space_receive_time_nanoseconds: NonZeroU64) {
        assert!(
            user_space_receive_time_nanoseconds >= self.kernel_receive_time_nanoseconds,
            "the user-space receive time must not precede the kernel receive time"
        );
        self.user_space_receive_time_nanoseconds = user_space_receive_time_nanoseconds;
    }

    /// Records when the WebSocket receive call could begin decoding this message.
    /// Panics if that time precedes the user-space receive time.
    pub fn record_decode_start(&mut self, decode_start_time_nanoseconds: NonZeroU64) {
        assert!(
            decode_start_time_nanoseconds >= self.user_space_receive_time_nanoseconds,
            "the decode start time must not precede the user-space receive time"
        );
        self.decode_start_time_nanoseconds = decode_start_time_nanoseconds;
    }

    /// Records when the TLS/WebSocket layer returned the decoded message.
    /// Panics if that time precedes the decode start time.
    pub fn record_tls_decoded(&mut self, tls_decoded_time_nanoseconds: NonZeroU64) {
        assert!(
            tls_decoded_time_nanoseconds >= self.decode_start_time_nanoseconds,
            "the TLS decoded time must not precede the decode start time"
        );
        self.tls_decoded_time_nanoseconds = tls_decoded_time_nanoseconds;
    }

    /// Records when the venue payload had been parsed into the message.
    /// Panics if that time precedes the TLS decoded time.
    pub fn record_parsed(&mut self, parsed_time_nanoseconds: NonZeroU64) {
        assert!(
            parsed_time_nanoseconds >= self.tls_decoded_time_nanoseconds,
            "the parsed time must not precede the TLS decoded time"
        );
        self.parsed_time_nanoseconds = parsed_time_nanoseconds;
    }

    /// Records when the provider began publishing, before serialization.
    /// Panics if that time precedes the parsed time.
    pub fn record_write(&mut self, write_time_nanoseconds: NonZeroU64) {
        assert!(
            write_time_nanoseconds >= self.parsed_time_nanoseconds,
            "the write time must not precede the parsed time"
        );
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
    fn new_initializes_every_phase_to_the_kernel_receive_time() {
        let metric = LatencyMetric::new(time(1_000));
        assert_eq!(metric.kernel_receive_time_nanoseconds, time(1_000));
        assert_eq!(metric.user_space_receive_time_nanoseconds, time(1_000));
        assert_eq!(metric.decode_start_time_nanoseconds, time(1_000));
        assert_eq!(metric.tls_decoded_time_nanoseconds, time(1_000));
        assert_eq!(metric.parsed_time_nanoseconds, time(1_000));
        assert_eq!(metric.write_time_nanoseconds, time(1_000));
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
    fn phases_may_share_the_same_timestamp() {
        let mut metric = LatencyMetric::new(time(1_000));
        metric.record_user_space_receive(time(1_000));
        metric.record_decode_start(time(1_000));
        metric.record_tls_decoded(time(1_000));
        metric.record_parsed(time(1_000));
        metric.record_write(time(1_000));
    }

    #[test]
    #[should_panic(
        expected = "the user-space receive time must not precede the kernel receive time"
    )]
    fn user_space_receive_cannot_precede_kernel_receive() {
        LatencyMetric::new(time(2_000)).record_user_space_receive(time(1_000));
    }

    #[test]
    #[should_panic(expected = "the decode start time must not precede the user-space receive time")]
    fn decode_start_cannot_precede_user_space_receive() {
        let mut metric = LatencyMetric::new(time(1_000));
        metric.record_user_space_receive(time(2_000));
        metric.record_decode_start(time(1_500));
    }

    #[test]
    #[should_panic(expected = "the TLS decoded time must not precede the decode start time")]
    fn tls_decoded_cannot_precede_decode_start() {
        let mut metric = LatencyMetric::new(time(1_000));
        metric.record_user_space_receive(time(2_000));
        metric.record_decode_start(time(3_000));
        metric.record_tls_decoded(time(2_500));
    }

    #[test]
    #[should_panic(expected = "the parsed time must not precede the TLS decoded time")]
    fn parsed_cannot_precede_tls_decoded() {
        let mut metric = LatencyMetric::new(time(1_000));
        metric.record_user_space_receive(time(2_000));
        metric.record_decode_start(time(3_000));
        metric.record_tls_decoded(time(4_000));
        metric.record_parsed(time(3_500));
    }

    #[test]
    #[should_panic(expected = "the write time must not precede the parsed time")]
    fn write_cannot_precede_parsed() {
        let mut metric = LatencyMetric::new(time(1_000));
        metric.record_user_space_receive(time(2_000));
        metric.record_decode_start(time(3_000));
        metric.record_tls_decoded(time(4_000));
        metric.record_parsed(time(5_000));
        metric.record_write(time(4_500));
    }
}
