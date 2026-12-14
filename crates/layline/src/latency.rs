// AI TODO: 这个文件的代码编排有问题, 不应该直接放入layline src, 更理想的位置是layline src celestia

//! One window's latency percentiles, as a strategy reports them to Phanes. The strategy prints a
//! report locally and sends the same value over Celestia, so the two views cannot drift apart.

use std::collections::HashMap;
use std::num::NonZeroU64;

use serde::{Deserialize, Serialize};

use crate::build::GIT_COMMIT_HASH;
use crate::time::NANOSECONDS_PER_SECOND;
use crate::types::RingKey;

const NANOSECONDS_PER_MICROSECOND: f64 = 1_000.0;

/// The latency of one window, measured and aggregated inside the strategy. This is what a strategy
/// reports over Celestia; it is not the raw samples, only the window's percentiles.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct LatencyReport {
    /// The commit the reporting strategy was built from; uncommitted changes are not reflected.
    pub commit_hash: String,
    pub window_start_nanoseconds: NonZeroU64,
    pub window_end_nanoseconds: NonZeroU64,
    /// One entry per ring that received at least one measured message. A ring with no samples in
    /// this window is absent rather than reported with empty percentiles.
    pub latencies: HashMap<RingKey, LatencyPercentilesReport>,
}

impl LatencyReport {
    /// Stamps the build's commit hash, so a report cannot name another commit than its own.
    pub fn new(
        window_start_nanoseconds: NonZeroU64,
        window_end_nanoseconds: NonZeroU64,
        latencies: HashMap<RingKey, LatencyPercentilesReport>,
    ) -> Self {
        Self {
            commit_hash: GIT_COMMIT_HASH.to_owned(),
            window_start_nanoseconds,
            window_end_nanoseconds,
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
        let commit_hash = &self.commit_hash;
        let mut lines = vec![format!(
            "latency over {duration_seconds:.0} s in µs, p50/p90/p99/p99.9/max; internal = provider + transport; network (BBO only) is venue event -> provider receive, commit {commit_hash}"
        )];
        let mut rows: Vec<(&RingKey, &LatencyPercentilesReport)> = self.latencies.iter().collect();
        rows.sort_by_key(|(ring_key, _)| ring_key.to_string());
        for (ring_key, report) in rows {
            let ring_key = ring_key.to_string();
            let sample_count = report.sample_count;
            let provider = format_latency_percentiles(&report.provider);
            let transport = format_latency_percentiles(&report.transport);
            let internal = format_latency_percentiles(&report.internal);
            let parse = format_latency_percentiles(&report.parse);
            let network = format_network(report);
            lines.push(format!(
                "{ring_key} n={sample_count} | provider {provider} | transport {transport} | internal {internal} | parse {parse} | network {network}"
            ));
        }
        if self.latencies.is_empty() {
            lines.push("no samples".to_owned());
        }
        lines
    }
}

/// The network column. A window with any negative sample reports no percentiles; the count says so
/// instead of making the column indistinguishable from a ring without BBO samples.
fn format_network(report: &LatencyPercentilesReport) -> String {
    if let Some(network) = &report.network {
        return format_latency_percentiles(network);
    }
    match report.negative_network_sample_count {
        0 => "-".to_owned(),
        negative => format!("- ({negative} negative)"),
    }
}

/// What one window reports for one ring: `provider`, `transport` and `parse` are measured once per
/// message; `internal` is their sum.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct LatencyPercentilesReport {
    pub sample_count: u64,
    pub provider: LatencyPercentiles,
    pub transport: LatencyPercentiles,
    pub internal: LatencyPercentiles,
    pub parse: LatencyPercentiles,
    /// How long after the venue's event time the provider read the message, for BBO only. The
    /// difference includes the clock offset between the venue and the machine, so it is an
    /// observed value, not a pure network round trip. `None` when there were no usable BBO exchange
    /// times, or when any of them was negative.
    pub network: Option<LatencyPercentiles>,
    /// How many BBO samples of this ring had a venue time later than the provider's receive time.
    /// Such a sample is not recorded in `network`; a non-zero count is why `network` is `None`.
    pub negative_network_sample_count: u64,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct LatencyPercentiles {
    pub p50: u64,
    pub p90: u64,
    pub p99: u64,
    pub p999: u64,
    pub max: u64,
}

fn format_latency_percentiles(percentiles: &LatencyPercentiles) -> String {
    let p50 = microseconds(percentiles.p50);
    let p90 = microseconds(percentiles.p90);
    let p99 = microseconds(percentiles.p99);
    let p999 = microseconds(percentiles.p999);
    let max = microseconds(percentiles.max);
    format!("{p50}/{p90}/{p99}/{p999}/{max}")
}

fn microseconds(nanoseconds: u64) -> String {
    format!("{:.2}", nanoseconds as f64 / NANOSECONDS_PER_MICROSECOND)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{test_instrument, test_topic};
    use crate::types::{Currency, Exchange, MarketDataType, UnderlyingType};

    fn percentiles(base: u64) -> LatencyPercentiles {
        LatencyPercentiles {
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
        network: Option<LatencyPercentiles>,
        negative_network_sample_count: u64,
    ) -> LatencyPercentilesReport {
        LatencyPercentilesReport {
            sample_count,
            provider: percentiles(1_000),
            transport: percentiles(2_000),
            internal: percentiles(3_000),
            parse: percentiles(4_000),
            network,
            negative_network_sample_count,
        }
    }

    fn report(latencies: HashMap<RingKey, LatencyPercentilesReport>) -> LatencyReport {
        LatencyReport::new(
            NonZeroU64::new(1_800_000_000_000_000_000).expect("not zero"),
            NonZeroU64::new(1_800_000_060_000_000_000).expect("not zero"),
            latencies,
        )
    }

    #[test]
    fn lines_are_sorted_and_show_every_metric_in_microseconds() {
        let report = report(HashMap::from([
            (
                ring_key(MarketDataType::Trade),
                percentiles_report(2, None, 0),
            ),
            (
                ring_key(MarketDataType::Bbo),
                percentiles_report(1, Some(percentiles(5_000)), 0),
            ),
        ]));
        let lines = report.format_lines();
        assert_eq!(3, lines.len(), "{lines:#?}");
        assert!(
            lines[0].starts_with("latency over 60 s in µs"),
            "{}",
            lines[0]
        );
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
            lines[1].contains("| parse 4.00/") && lines[1].contains("| network 5.00/"),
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
        assert_eq!(
            "no samples",
            report(HashMap::new())
                .format_lines()
                .last()
                .expect("the header is there")
        );
    }

    #[test]
    fn a_missing_network_column_names_the_negative_samples() {
        let report = report(HashMap::from([(
            ring_key(MarketDataType::Bbo),
            percentiles_report(5, None, 3),
        )]));
        let lines = report.format_lines();
        assert!(
            lines[1].ends_with("| network - (3 negative)"),
            "{}",
            lines[1]
        );
    }
}
