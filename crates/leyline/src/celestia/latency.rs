//! One window's latency percentiles, as a strategy reports them to Phanes. The strategy prints a
//! report locally and sends the same value over Celestia, so the two views cannot drift apart.

use std::collections::HashMap;
use std::num::NonZeroU64;

use serde::{Deserialize, Serialize};

use crate::build::GIT_COMMIT_HASH;
use crate::time::{NANOSECONDS_PER_MICROSECOND, NANOSECONDS_PER_SECOND};
use crate::types::RingKey;

/// One window's latency: what the strategy measured, which build measured it, and what the host's
/// CPUs did meanwhile. This is what a strategy reports over Celestia; it is not the raw messages,
/// only the window's percentiles.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct LatencyReport {
    /// The commit the reporting strategy was built from; uncommitted changes are not reflected.
    pub commit_hash: String,
    pub window_start_nanoseconds: NonZeroU64,
    pub window_end_nanoseconds: NonZeroU64,
    /// The share of all CPUs' time the hypervisor took away during the window, from the steal field
    /// of `/proc/stat`; it is the number `top` prints as `%st`, averaged over the window. A high
    /// value explains large latencies without the code being at fault: the virtual CPUs were
    /// descheduled.
    pub steal_percent: f32,
    /// One entry per ring that received at least one measured message. A ring with no samples in
    /// this window is absent rather than reported with empty percentiles.
    pub latencies: HashMap<RingKey, LatencyPercentiles>,
}

impl LatencyReport {
    /// Stamps the build's commit hash, so a report cannot name another commit than its own.
    pub fn new(
        window_start_nanoseconds: NonZeroU64,
        window_end_nanoseconds: NonZeroU64,
        steal_percent: f32,
        latencies: HashMap<RingKey, LatencyPercentiles>,
    ) -> Self {
        Self {
            commit_hash: GIT_COMMIT_HASH.to_owned(),
            window_start_nanoseconds,
            window_end_nanoseconds,
            steal_percent,
            latencies,
        }
    }

    /// One header and one line per ring, in microseconds, sorted by ring name.
    pub fn format_lines(&self) -> Vec<String> {
        let duration_nanoseconds = self
            .window_end_nanoseconds
            .get()
            .saturating_sub(self.window_start_nanoseconds.get());
        let duration_seconds = duration_nanoseconds as f64 / NANOSECONDS_PER_SECOND as f64;
        let steal = self.steal_percent;
        let commit_hash = &self.commit_hash;
        let mut lines = vec![format!(
            "latency over {duration_seconds:.0} s in µs, p50/p90/p99/p99.9/max; provider = wait + decode + parse + queue; internal = provider + transport + strategy_parse; network (BBO only) is venue event -> kernel receive; steal {steal:.1}%; commit {commit_hash}"
        )];
        let mut rows: Vec<(&RingKey, &LatencyPercentiles)> = self.latencies.iter().collect();
        rows.sort_by_key(|(ring_key, _)| ring_key.to_string());
        for (ring_key, report) in rows {
            let ring_key = ring_key.to_string();
            let sample_count = report.sample_count;
            let provider = format_percentiles(&report.provider);
            let provider_wait = format_percentiles(&report.provider_wait);
            let provider_decode = format_percentiles(&report.provider_decode);
            let provider_parse = format_percentiles(&report.provider_parse);
            let provider_queue = format_percentiles(&report.provider_queue);
            let transport = format_percentiles(&report.transport);
            let internal = format_percentiles(&report.internal);
            let strategy_parse = format_percentiles(&report.strategy_parse);
            let network = format_network(report);
            lines.push(format!(
                "{ring_key} n={sample_count} | provider {provider} | wait {provider_wait} | decode {provider_decode} | parse {provider_parse} | queue {provider_queue} | transport {transport} | internal {internal} | strategy_parse {strategy_parse} | network {network}"
            ));
        }
        if self.latencies.is_empty() {
            lines.push("no samples".to_owned());
        }
        lines
    }
}

/// The network column. Positive percentiles are always shown when present, with any negative
/// sample count appended so clock skew is visible without hiding the rest of the window.
fn format_network(report: &LatencyPercentiles) -> String {
    match (&report.network, report.negative_network_sample_count) {
        (Some(network), 0) => format_percentiles(network),
        (Some(network), negative) => {
            let percentiles = format_percentiles(network);
            format!("{percentiles} ({negative} negative)")
        }
        (None, 0) => "-".to_owned(),
        (None, negative) => format!("- ({negative} negative)"),
    }
}

/// One ring's latency percentiles for one window. `provider_wait`, `provider_decode`,
/// `provider_parse` and `provider_queue` are the phases of `provider`; `internal` is the sum of
/// `provider`, `transport` and `strategy_parse`.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct LatencyPercentiles {
    pub sample_count: u64,
    pub provider: Percentiles,
    /// From the kernel receive timestamp to the userspace socket read.
    pub provider_wait: Percentiles,
    /// The TLS/WebSocket layer: from the effective decode start (the later of the socket read and the receive call start) to the decoded message.
    pub provider_decode: Percentiles,
    /// The exchange payload decode, from the decoded WebSocket message to the parsed message.
    pub provider_parse: Percentiles,
    /// Waiting behind earlier messages and in the publish queue.
    pub provider_queue: Percentiles,
    pub transport: Percentiles,
    pub internal: Percentiles,
    pub strategy_parse: Percentiles,
    /// How long after the venue's event time the kernel received the message, for BBO only. The
    /// difference includes the clock offset between the venue and the machine, so it is an
    /// observed value, not a pure network round trip. `None` only when there were no positive BBO
    /// network samples in this window.
    pub network: Option<Percentiles>,
    /// How many BBO samples of this ring had a venue time later than the kernel receive time.
    /// Such samples are counted here rather than recorded in `network`.
    pub negative_network_sample_count: u64,
}

/// Five percentiles of one latency metric, in nanoseconds.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Percentiles {
    pub p50: u64,
    pub p90: u64,
    pub p99: u64,
    pub p999: u64,
    pub max: u64,
}

fn format_percentiles(percentiles: &Percentiles) -> String {
    let p50 = percentiles.p50 as f64 / NANOSECONDS_PER_MICROSECOND as f64;
    let p90 = percentiles.p90 as f64 / NANOSECONDS_PER_MICROSECOND as f64;
    let p99 = percentiles.p99 as f64 / NANOSECONDS_PER_MICROSECOND as f64;
    let p999 = percentiles.p999 as f64 / NANOSECONDS_PER_MICROSECOND as f64;
    let max = percentiles.max as f64 / NANOSECONDS_PER_MICROSECOND as f64;
    format!("{p50:.2}/{p90:.2}/{p99:.2}/{p999:.2}/{max:.2}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{test_instrument, test_topic};
    use crate::types::{Currency, Exchange, MarketDataType, UnderlyingType};

    fn percentiles(base: u64) -> Percentiles {
        Percentiles {
            p50: base,
            p90: base * 2,
            p99: base * 3,
            p999: base * 4,
            max: base * 5,
        }
    }

    fn ring_key(market_data_type: MarketDataType) -> RingKey {
        test_topic(
            test_instrument(
                Exchange::Binance,
                Currency::Btc,
                Currency::Usdt,
                UnderlyingType::Perpetual,
            ),
            market_data_type,
        )
        .ring_key()
    }

    fn percentiles_report(
        sample_count: u64,
        network: Option<Percentiles>,
        negative_network_sample_count: u64,
    ) -> LatencyPercentiles {
        LatencyPercentiles {
            sample_count,
            provider: percentiles(1_000),
            provider_wait: percentiles(1_000),
            provider_decode: percentiles(1_000),
            provider_parse: percentiles(1_000),
            provider_queue: percentiles(1_000),
            transport: percentiles(2_000),
            internal: percentiles(3_000),
            strategy_parse: percentiles(4_000),
            network,
            negative_network_sample_count,
        }
    }

    fn report(
        steal_percent: f32,
        latencies: HashMap<RingKey, LatencyPercentiles>,
    ) -> LatencyReport {
        LatencyReport::new(
            NonZeroU64::new(1_800_000_000_000_000_000).expect("not zero"),
            NonZeroU64::new(1_800_000_060_000_000_000).expect("not zero"),
            steal_percent,
            latencies,
        )
    }

    #[test]
    fn lines_are_sorted_and_show_every_metric_in_microseconds() {
        let report = report(
            30.0,
            HashMap::from([
                (
                    ring_key(MarketDataType::Trade),
                    percentiles_report(2, None, 0),
                ),
                (
                    ring_key(MarketDataType::Bbo),
                    percentiles_report(1, Some(percentiles(5_000)), 0),
                ),
            ]),
        );
        let lines = report.format_lines();
        assert_eq!(3, lines.len(), "{lines:#?}");
        assert!(
            lines[0].starts_with("latency over 60 s in µs"),
            "{}",
            lines[0]
        );
        assert!(lines[0].contains("steal 30.0%"), "{}", lines[0]);
        assert!(lines[0].contains(&report.commit_hash), "{}", lines[0]);
        assert!(
            lines[1].starts_with("Binance/PERP/BBO n=1 | provider 1.00/2.00/3.00/4.00/5.00"),
            "{}",
            lines[1]
        );
        assert!(
            lines[1].contains("| transport 2.00/") && lines[1].contains("| internal 3.00/"),
            "{}",
            lines[1]
        );
        assert!(
            lines[1].contains("| wait 1.00/")
                && lines[1].contains("| decode 1.00/")
                && lines[1].contains("| parse 1.00/")
                && lines[1].contains("| queue 1.00/"),
            "{}",
            lines[1]
        );
        assert!(
            lines[1].contains("| strategy_parse 4.00/") && lines[1].contains("| network 5.00/"),
            "{}",
            lines[1]
        );
        assert!(
            lines[2].starts_with("Binance/PERP/TRADE n=2") && lines[2].ends_with("| network -"),
            "{}",
            lines[2]
        );
    }

    #[test]
    fn a_window_without_samples_says_so() {
        let report = report(0.0, HashMap::new());
        let lines = report.format_lines();
        assert!(lines[0].contains("steal 0.0%"), "{}", lines[0]);
        assert_eq!("no samples", lines.last().expect("the header is there"));
    }

    #[test]
    fn network_column_shows_negative_count_with_or_without_percentiles() {
        let missing = report(
            0.0,
            HashMap::from([(
                ring_key(MarketDataType::Bbo),
                percentiles_report(5, None, 3),
            )]),
        );
        let missing_lines = missing.format_lines();
        assert!(
            missing_lines[1].ends_with("| network - (3 negative)"),
            "{}",
            missing_lines[1]
        );

        let mixed = report(
            0.0,
            HashMap::from([(
                ring_key(MarketDataType::Bbo),
                percentiles_report(5, Some(percentiles(5_000)), 2),
            )]),
        );
        let mixed_lines = mixed.format_lines();
        assert!(
            mixed_lines[1].ends_with("| network 5.00/10.00/15.00/20.00/25.00 (2 negative)"),
            "{}",
            mixed_lines[1]
        );
    }
}
