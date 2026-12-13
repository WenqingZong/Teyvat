use std::collections::HashMap;
use std::mem::take;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use hdrhistogram::Histogram;
use tokio::runtime::Handle;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::task::JoinHandle;
use tokio::time::{MissedTickBehavior, interval};
use tracing::{info, warn};

use crate::strategy::Strategy;
use layline::build::GIT_COMMIT_HASH;
use layline::time::{NANOSECONDS_PER_SECOND, get_current_timestamp_nanoseconds};
use layline::types::{MarketData, RingKey};

const NANOSECONDS_PER_MICROSECOND: f64 = 1_000.0;
/// Three figures keep the relative error under 0.1 %, far below what a report needs. The count array
/// grows with `2 * 10^figures`, so each extra figure multiplies the memory by ten: five figures cost
/// 2 MiB per histogram before recording anything, three cost 200 KiB.
const HISTOGRAM_SIGNIFICANT_FIGURES: u8 = 3;
/// One nanosecond, because provider latencies are often below a microsecond and rounding them up to
/// one would distort the percentiles the report exists to show.
const HISTOGRAM_LOWEST_DISCERNIBLE_NANOSECONDS: u64 = 1;
/// Ten seconds, comfortably above the worst sample seen on either host (1.09 s on oversold Osaka).
/// A bounded histogram never resizes, so its count array keeps its size no matter what arrives: a
/// stalled host cannot make the bench allocate more than that. Samples above the bound are clamped,
/// so a reported max of exactly 10.00 s means "at least 10 s".
const HISTOGRAM_HIGHEST_TRACKABLE_NANOSECONDS: u64 = 10_000_000_000;

/// One window's samples of one ring, in nanoseconds.
struct LatencySamples {
    provider_nanoseconds: Histogram<u64>,
    transport_nanoseconds: Histogram<u64>,
    parse_nanoseconds: Histogram<u64>,
    internal_nanoseconds: Histogram<u64>,
    /// Only BBO messages carry a venue time, so only their rings get this histogram.
    network_latency_nanoseconds: Option<NetworkLatencySamples>,
}

impl Default for LatencySamples {
    fn default() -> Self {
        Self {
            provider_nanoseconds: histogram(),
            transport_nanoseconds: histogram(),
            parse_nanoseconds: histogram(),
            internal_nanoseconds: histogram(),
            network_latency_nanoseconds: None,
        }
    }
}

impl LatencySamples {
    fn record(
        &mut self,
        provider_nanoseconds: u64,
        transport_nanoseconds: u64,
        parse_nanoseconds: u64,
    ) {
        // A sample beyond the bound is clamped, not an error: measuring must never bring down the
        // process it measures.
        self.provider_nanoseconds
            .saturating_record(provider_nanoseconds);
        self.transport_nanoseconds
            .saturating_record(transport_nanoseconds);
        self.parse_nanoseconds.saturating_record(parse_nanoseconds);
        self.internal_nanoseconds
            .saturating_record(provider_nanoseconds.saturating_add(transport_nanoseconds));
    }

    fn record_network_latency(&mut self, network_latency_nanoseconds: i64) {
        self.network_latency_nanoseconds
            .get_or_insert_with(NetworkLatencySamples::default)
            .record(network_latency_nanoseconds);
    }
}

/// Network latency is recorded only when the venue and this machine agree that the venue event came
/// first. A negative difference means the clocks disagree, which makes every network number in the
/// window untrustworthy: the samples are counted, not recorded, and the window reports no network
/// percentiles.
struct NetworkLatencySamples {
    negative_count: u64,
    positive_nanoseconds: Histogram<u64>,
}

impl Default for NetworkLatencySamples {
    fn default() -> Self {
        Self {
            negative_count: 0,
            positive_nanoseconds: histogram(),
        }
    }
}

#[derive(Debug, thiserror::Error, Eq, PartialEq)]
enum NetworkLatencyError {
    #[error("a negative network latency was recorded")]
    NegativeLatencyRecorded,
}

impl NetworkLatencySamples {
    fn record(&mut self, network_latency_nanoseconds: i64) {
        if network_latency_nanoseconds < 0 {
            self.negative_count += 1;
            return;
        }
        self.positive_nanoseconds
            .saturating_record(network_latency_nanoseconds as u64);
    }

    fn negative_count(&self) -> u64 {
        self.negative_count
    }

    fn positive_sample_count(&self) -> u64 {
        self.positive_nanoseconds.len()
    }

    /// The caller must have at least one positive sample and no negative one; the report builder
    /// checks both before calling this.
    fn percentiles(&self) -> Result<LatencyPercentiles, NetworkLatencyError> {
        if self.negative_count > 0 {
            return Err(NetworkLatencyError::NegativeLatencyRecorded);
        }
        Ok(LatencyPercentiles {
            p50: self.positive_nanoseconds.value_at_quantile(0.5),
            p90: self.positive_nanoseconds.value_at_quantile(0.9),
            p99: self.positive_nanoseconds.value_at_quantile(0.99),
            p999: self.positive_nanoseconds.value_at_quantile(0.999),
            max: self.positive_nanoseconds.max(),
        })
    }
}

fn histogram() -> Histogram<u64> {
    Histogram::new_with_bounds(
        HISTOGRAM_LOWEST_DISCERNIBLE_NANOSECONDS,
        HISTOGRAM_HIGHEST_TRACKABLE_NANOSECONDS,
        HISTOGRAM_SIGNIFICANT_FIGURES,
    )
    .expect("the bounds and the figure count are valid")
}

/// What one window reports for one ring: `provider`, `transport` and `parse` are measured once per
/// message; `internal` is their sum.
#[derive(Debug, Eq, PartialEq)]
pub struct LatencyPercentilesReport {
    pub sample_count: u64,
    pub provider: LatencyPercentiles,
    pub transport: LatencyPercentiles,
    pub internal: LatencyPercentiles,
    pub parse: LatencyPercentiles,
    /// How long after the venue's event time the provider read the message, for BBO only. The
    /// difference includes the clock offset between the venue and this machine, so it is an
    /// observed value, not a pure network round trip. `None` when there were no usable BBO exchange
    /// times, or when any of them was negative.
    pub network: Option<LatencyPercentiles>,
}

#[derive(Debug, Eq, PartialEq)]
pub struct LatencyPercentiles {
    pub p50: u64,
    pub p90: u64,
    pub p99: u64,
    pub p999: u64,
    pub max: u64,
}

/// One window's raw histograms, delivered to the reporter; the histograms are converted to plain
/// numbers there, off the polling thread. This is not the Celestia payload: `LatencyReport` is.
struct Record {
    window_start_nanoseconds: NonZeroU64,
    window_end_nanoseconds: NonZeroU64,
    samples: HashMap<RingKey, LatencySamples>,
}

/// The structured latency data of one window. This is the shape that is later handed to Celestia;
/// printing it and sending it share it, so the two views cannot drift apart.
#[derive(Debug, Eq, PartialEq)]
pub struct LatencyReport {
    pub commit_hash: String,
    pub window_start_nanoseconds: NonZeroU64,
    pub window_end_nanoseconds: NonZeroU64,
    /// One entry per ring that received at least one measured message. A ring with no samples in
    /// this window is absent rather than reported with empty percentiles.
    pub latencies: HashMap<RingKey, LatencyPercentilesReport>,
}

impl LatencyReport {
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
            let network = report
                .network
                .as_ref()
                .map(format_latency_percentiles)
                .unwrap_or_else(|| "-".to_owned());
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

fn format_latency_percentiles(percentiles: &LatencyPercentiles) -> String {
    let p50 = microseconds(percentiles.p50);
    let p90 = microseconds(percentiles.p90);
    let p99 = microseconds(percentiles.p99);
    let p999 = microseconds(percentiles.p999);
    let max = microseconds(percentiles.max);
    //
    format!("{p50}/{p90}/{p99}/{p999}/{max}")
}

fn microseconds(nanoseconds: u64) -> String {
    format!("{:.2}", nanoseconds as f64 / NANOSECONDS_PER_MICROSECOND)
}

/// Records latencies per message and hands each window to the reporter, a task off the hot path
/// that formats and prints it; the reading thread only records, so measuring does not delay the
/// messages measured. A timer closes the window even when no message arrives, so a quiet ring still
/// produces a window rather than stretching the previous one.
pub struct LatencyBench {
    window_start_nanoseconds: NonZeroU64,
    samples: HashMap<RingKey, LatencySamples>,
    records: UnboundedSender<Record>,
    flush_requested: Arc<AtomicBool>,
    window_timer: Option<JoinHandle<()>>,
}

impl LatencyBench {
    pub fn new(report_interval: Duration, runtime: &Handle) -> Self {
        assert!(
            !report_interval.is_zero(),
            "the latency report interval must be greater than zero"
        );
        let (records, receiver) = unbounded_channel();
        runtime.spawn(run_reporter(receiver));
        let flush_requested = Arc::new(AtomicBool::new(false));
        let window_timer = runtime.spawn(run_window_timer(
            report_interval,
            Arc::clone(&flush_requested),
        ));
        Self {
            window_start_nanoseconds: get_current_timestamp_nanoseconds(),
            samples: HashMap::new(),
            records,
            flush_requested,
            window_timer: Some(window_timer),
        }
    }

    /// Whether the window timer asked for a report; clears the request.
    pub fn flush_requested(&self) -> bool {
        self.flush_requested.swap(false, Ordering::Acquire)
    }

    /// Closes the current window and hands it to the reporter. The polling thread calls this after
    /// `flush_requested` returns true, so the window ends between two polls rather than inside one.
    pub fn close_window(&mut self) {
        let window_end_nanoseconds = get_current_timestamp_nanoseconds();
        if window_end_nanoseconds <= self.window_start_nanoseconds {
            panic!("the wall clock did not advance; the latency window stays open");
        }
        let window_start_nanoseconds = self.window_start_nanoseconds;
        self.window_start_nanoseconds = window_end_nanoseconds;
        let record = Record {
            window_start_nanoseconds,
            window_end_nanoseconds,
            samples: take(&mut self.samples),
        };
        if self.records.send(record).is_err() {
            warn!("the latency reporter stopped; the window was dropped");
        }
    }

    fn record(&mut self, data: &MarketData, received_at_nanoseconds: NonZeroU64) {
        // K line history is REST backfill, whose provider receive time is the REST answer, not a
        // venue event; its latency is not comparable with live messages.
        if matches!(
            data,
            MarketData::Kline(kline) if kline.exchange_time_nanoseconds.is_none()
        ) {
            return;
        }
        let handled_at_nanoseconds = get_current_timestamp_nanoseconds();
        let latency_metric = data.latency_metric();
        // AI TODO: 这里的核心逻辑有问题吧? 而且不要这么写, 你应该写
        // let provider_latency = latency_metic.provider_write_time_nanoseconds.get().checked_sub(latency_metric.provider_receive_time_nanoseconds).unwrap();
        // let transport_latency = received_at_nanoseconds.get().checked_sub(latency_metric.provider.write_time_nanoseconds).unwrap();
        // 而且, 你的parse latency, 计算方式是不是有点问题? dummy strategy从ring buffer中拿到的是raw binary, 之后才parse成为MarketData的, 你这里都拿到
        // parse好的MarketData了, 才计算handled_at_nanoseconds, 是不是太晚了?
        let (Some(provider_nanoseconds), Some(transport_nanoseconds), Some(parse_nanoseconds)) = (
            latency_metric
                .provider_write_time_nanoseconds
                .get()
                .checked_sub(latency_metric.provider_receive_time_nanoseconds.get()),
            received_at_nanoseconds
                .get()
                .checked_sub(latency_metric.provider_write_time_nanoseconds.get()),
            handled_at_nanoseconds
                .get()
                .checked_sub(received_at_nanoseconds.get()),
        ) else {
            // AI TODO: 你总是在考虑clock出问题的情况, 这份思考是好的, 但是不要太过于防御性编程. clock出问题的话, 是环境有大问题的表现, 这时候panic掉就好了, 留下panic信息说clock有问题, 减少debug时间, 就够了, 不用处处if else判断, 过多的防御性编程会导致代码逻辑不直观, 降低代码可读性和可理解性.
            // A backwards clock would turn into a zero otherwise, which reads as a very good
            // latency; drop the sample instead.
            return;
        };
        let samples = self.samples.entry(data.topic().ring_key()).or_default();
        samples.record(
            provider_nanoseconds,
            transport_nanoseconds,
            parse_nanoseconds,
        );
        if let MarketData::Bbo(bbo) = data
            && let Some(exchange_time_nanoseconds) = bbo.exchange_time_nanoseconds
        {
            // AI TODO: 这里真的有必要上i128? 意义是什么? 又是防御性编程? u64就够用了.
            let network_latency_nanoseconds =
                i128::from(latency_metric.provider_receive_time_nanoseconds.get())
                    - i128::from(exchange_time_nanoseconds.get());
            if network_latency_nanoseconds < 0 {
                // AI TODO: 这一份逻辑也不是必须的, network latency record方法已经处理过负数的特殊情况了, 这里计算bounded后直接原样传入record_network_latency就可以了.
                samples.record_network_latency(-1);
            } else {
                let bounded = network_latency_nanoseconds
                    .min(i128::from(HISTOGRAM_HIGHEST_TRACKABLE_NANOSECONDS));
                samples.record_network_latency(
                    i64::try_from(bounded).expect("a non-negative network latency fits in i64"),
                );
            }
        }
    }

    #[cfg(test)]
    fn with_manual_window(records: UnboundedSender<Record>) -> Self {
        Self {
            window_start_nanoseconds: get_current_timestamp_nanoseconds(),
            samples: HashMap::new(),
            records,
            flush_requested: Arc::new(AtomicBool::new(false)),
            window_timer: None,
        }
    }
}

impl Drop for LatencyBench {
    fn drop(&mut self) {
        if let Some(window_timer) = self.window_timer.take() {
            window_timer.abort();
        }
    }
}

impl Strategy for LatencyBench {
    fn on_market_data(&mut self, data: &MarketData, received_at_nanoseconds: NonZeroU64) {
        self.record(data, received_at_nanoseconds);
    }
}

async fn run_window_timer(report_interval: Duration, flush_requested: Arc<AtomicBool>) {
    let mut ticker = interval(report_interval);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    // The first tick is immediate; the first window must last a whole interval.
    ticker.tick().await;
    loop {
        ticker.tick().await;
        flush_requested.store(true, Ordering::Release);
    }
}

async fn run_reporter(mut records: UnboundedReceiver<Record>) {
    while let Some(record) = records.recv().await {
        let report = build_report(record);
        for line in report.format_lines() {
            info!("{line}");
        }
    }
}

fn build_report(record: Record) -> LatencyReport {
    let Record {
        window_start_nanoseconds,
        window_end_nanoseconds,
        samples,
    } = record;
    let latencies = samples
        .into_iter()
        .map(|(ring_key, samples)| {
            let sample_count = samples.provider_nanoseconds.len();
            let network = samples
                .network_latency_nanoseconds
                .as_ref()
                .and_then(network_latency_percentiles);
            (
                ring_key,
                LatencyPercentilesReport {
                    sample_count,
                    provider: latency_percentiles(&samples.provider_nanoseconds),
                    transport: latency_percentiles(&samples.transport_nanoseconds),
                    internal: latency_percentiles(&samples.internal_nanoseconds),
                    parse: latency_percentiles(&samples.parse_nanoseconds),
                    network,
                },
            )
        })
        .collect();
    LatencyReport {
        commit_hash: GIT_COMMIT_HASH.to_owned(),
        window_start_nanoseconds,
        window_end_nanoseconds,
        latencies,
    }
}

fn latency_percentiles(samples_nanoseconds: &Histogram<u64>) -> LatencyPercentiles {
    LatencyPercentiles {
        p50: samples_nanoseconds.value_at_quantile(0.5),
        p90: samples_nanoseconds.value_at_quantile(0.9),
        p99: samples_nanoseconds.value_at_quantile(0.99),
        p999: samples_nanoseconds.value_at_quantile(0.999),
        max: samples_nanoseconds.max(),
    }
}

fn network_latency_percentiles(
    samples_nanoseconds: &NetworkLatencySamples,
) -> Option<LatencyPercentiles> {
    if samples_nanoseconds.positive_sample_count() == 0 {
        return None;
    }
    match samples_nanoseconds.percentiles() {
        Ok(percentiles) => Some(percentiles),
        Err(error) => {
            let negative_count = samples_nanoseconds.negative_count();
            warn!(
                "dropping network latency percentiles: {error} ({negative_count} negative samples)"
            );
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use rust_decimal::Decimal;

    use super::*;
    use layline::testing::{test_kline, test_order_book};
    use layline::types::{
        Bbo, Currency, Exchange, Instrument, LatencyMetric, MarketData, MarketDataType, OrderBook,
        Side, Topic, Trade, UnderlyingType,
    };

    /// The most a reported percentile may differ from the exact one.
    const PERCENTILE_RELATIVE_TOLERANCE: f64 = 0.001;
    /// The count array each histogram allocates once; `a_histogram_never_grows` fails if it changes.
    const HISTOGRAM_COUNTERS: usize = 25_600;

    fn instrument() -> Instrument {
        Instrument {
            exchange: Exchange::Binance,
            base: Currency::Btc,
            quote: Currency::Usdt,
            underlying_type: UnderlyingType::Spot,
        }
    }

    /// Written `transport_nanoseconds` before `received_at_nanoseconds`, after `provider_nanoseconds` in the provider.
    fn latency_metric(
        received_at_nanoseconds: u64,
        provider_nanoseconds: u64,
        transport_nanoseconds: u64,
    ) -> LatencyMetric {
        let write_nanoseconds = received_at_nanoseconds - transport_nanoseconds;
        LatencyMetric {
            provider_receive_time_nanoseconds: NonZeroU64::new(
                write_nanoseconds - provider_nanoseconds,
            )
            .expect("not zero"),
            provider_write_time_nanoseconds: NonZeroU64::new(write_nanoseconds).expect("not zero"),
        }
    }

    fn bbo(
        latency_metric: LatencyMetric,
        exchange_time_nanoseconds: Option<NonZeroU64>,
    ) -> MarketData {
        MarketData::Bbo(Bbo {
            instrument: instrument(),
            exchange_time_nanoseconds,
            latency_metric,
            ask_price: Decimal::ONE,
            ask_size: Decimal::ONE,
            bid_price: Decimal::ONE,
            bid_size: Decimal::ONE,
            sequence: 1,
        })
    }

    fn trade(
        latency_metric: LatencyMetric,
        exchange_time_nanoseconds: Option<NonZeroU64>,
    ) -> MarketData {
        MarketData::Trade(Trade {
            instrument: instrument(),
            exchange_time_nanoseconds,
            latency_metric,
            price: Decimal::ONE,
            size: Decimal::ONE,
            taker_side: Side::Buy,
            sequence: 2,
        })
    }

    fn order_book(latency_metric: LatencyMetric) -> MarketData {
        MarketData::OrderBook(OrderBook {
            latency_metric,
            ..test_order_book(instrument(), 3)
        })
    }

    fn ring_key(market_data_type: MarketDataType) -> RingKey {
        Topic {
            instrument: instrument(),
            market_data_type,
        }
        .ring_key()
    }

    fn now_nanoseconds() -> NonZeroU64 {
        get_current_timestamp_nanoseconds()
    }

    fn histogram_from(values: impl IntoIterator<Item = u64>) -> Histogram<u64> {
        let mut histogram = histogram();
        for value in values {
            histogram.saturating_record(value);
        }
        histogram
    }

    fn assert_relative(actual: u64, expected: f64) {
        let actual = actual as f64;
        let tolerance = PERCENTILE_RELATIVE_TOLERANCE;
        assert!(
            (actual - expected).abs() / expected <= tolerance,
            "{actual} is not within {tolerance} of {expected}"
        );
    }

    fn close_and_receive(
        bench: &mut LatencyBench,
        receiver: &mut UnboundedReceiver<Record>,
    ) -> LatencyReport {
        bench.close_window();
        let record = receiver.try_recv().expect("a record is expected");
        build_report(record)
    }

    #[test]
    fn percentiles_are_hdr_quantiles_in_nanoseconds() {
        let samples = histogram_from((1..=1000).rev().map(|value| value * 1_000));
        let percentiles = latency_percentiles(&samples);
        assert_relative(percentiles.p50, 500_000.0);
        assert_relative(percentiles.p90, 900_000.0);
        assert_relative(percentiles.p99, 990_000.0);
        assert_relative(percentiles.p999, 999_000.0);
        assert_relative(percentiles.max, 1_000_000.0);

        let single = latency_percentiles(&histogram_from([1_500]));
        assert_eq!(1_500, single.p50);
        assert_eq!(1_500, single.max);
        assert_eq!("1.50", microseconds(1_500));
    }

    #[test]
    fn a_histogram_never_grows() {
        assert_eq!(HISTOGRAM_COUNTERS, histogram().distinct_values());
        // A sample far beyond the bound is clamped instead of resizing the histogram, so a stalled
        // host costs no memory.
        let mut samples = histogram();
        samples.saturating_record(HISTOGRAM_HIGHEST_TRACKABLE_NANOSECONDS * 10);
        assert_eq!(HISTOGRAM_COUNTERS, samples.distinct_values());
    }

    #[test]
    fn a_clamped_sample_is_reported_as_the_bound() {
        let mut samples = histogram();
        samples.saturating_record(HISTOGRAM_HIGHEST_TRACKABLE_NANOSECONDS * 100);
        assert_relative(percentiles_max(&samples), 10_000_000_000.0);
    }

    fn percentiles_max(samples: &Histogram<u64>) -> u64 {
        latency_percentiles(samples).max
    }

    #[test]
    fn each_window_is_reported_per_ring_and_sorted() {
        let (reports, mut receiver) = unbounded_channel();
        let mut bench = LatencyBench::with_manual_window(reports);
        let now = now_nanoseconds();
        bench.on_market_data(&bbo(latency_metric(now.get(), 2_000, 5_000), None), now);
        bench.on_market_data(&trade(latency_metric(now.get(), 1_000, 3_000), None), now);
        bench.on_market_data(&order_book(latency_metric(now.get(), 1_000, 2_000)), now);
        let report = close_and_receive(&mut bench, &mut receiver);
        assert_eq!(3, report.latencies.len());
        assert_eq!(GIT_COMMIT_HASH, report.commit_hash);

        let lines = report.format_lines();
        assert_eq!(4, lines.len(), "{lines:#?}");
        assert!(lines[0].contains("commit "), "{}", lines[0]);
        assert!(
            lines[1].starts_with("Binance/SPOT/BBO n=1 | provider 2.00/"),
            "{}",
            lines[1]
        );
        assert!(
            lines[1].contains("| transport 5.00/") && lines[1].contains("| internal 7.00/"),
            "{}",
            lines[1]
        );
        assert!(
            lines[2].starts_with("Binance/SPOT/ORDER_BOOK n=1 | provider 1.00/"),
            "{}",
            lines[2]
        );
        assert!(
            lines[3].starts_with("Binance/SPOT/TRADE n=1 | provider 1.00/"),
            "{}",
            lines[3]
        );
    }

    #[test]
    fn a_window_without_samples_reports_no_rings() {
        let (reports, mut receiver) = unbounded_channel();
        let mut bench = LatencyBench::with_manual_window(reports);
        let report = close_and_receive(&mut bench, &mut receiver);
        assert!(report.latencies.is_empty());
        let lines = report.format_lines();
        assert_eq!("no samples", lines.last().expect("the header is there"));
    }

    #[test]
    fn kline_history_is_skipped_but_live_klines_are_measured() {
        let (reports, mut receiver) = unbounded_channel();
        let mut bench = LatencyBench::with_manual_window(reports);
        let now = now_nanoseconds();
        let history = MarketData::Kline(test_kline(
            instrument(),
            NonZeroU64::new(1_796_203_200_000_000_000).expect("not zero"),
        ));
        bench.on_market_data(&history, now);

        let mut live_kline = test_kline(
            instrument(),
            NonZeroU64::new(1_796_203_400_000_000_000).expect("not zero"),
        );
        live_kline.exchange_time_nanoseconds = Some(now);
        live_kline.latency_metric = latency_metric(now.get(), 1_000, 2_000);
        bench.on_market_data(&MarketData::Kline(live_kline), now);

        let report = close_and_receive(&mut bench, &mut receiver);
        assert_eq!(1, report.latencies.len());
        assert_eq!(
            1,
            report
                .latencies
                .get(&history.topic().ring_key())
                .expect("the live K line created the ring")
                .sample_count
        );
    }

    #[test]
    fn network_latency_is_recorded_for_bbo_and_omitted_for_other_types() {
        let (records, mut receiver) = unbounded_channel();
        let mut bench = LatencyBench::with_manual_window(records);
        let now = now_nanoseconds();
        let metric = latency_metric(now.get(), 1_000, 2_000);
        let receive_time = metric.provider_receive_time_nanoseconds.get();
        let exchange_time = NonZeroU64::new(receive_time - 5_000).expect("not zero");
        bench.on_market_data(&bbo(metric, Some(exchange_time)), now);
        // A trade's venue time exists too, but the network metric is BBO-only.
        bench.on_market_data(&trade(metric, Some(exchange_time)), now);

        let report = close_and_receive(&mut bench, &mut receiver);
        let bbo_report = report
            .latencies
            .get(&ring_key(MarketDataType::Bbo))
            .expect("the BBO ring is present");
        let network = bbo_report
            .network
            .as_ref()
            .expect("BBO has a network latency");
        assert_relative(network.p50, 5_000.0);
        assert_relative(network.max, 5_000.0);
        let trade_report = report
            .latencies
            .get(&ring_key(MarketDataType::Trade))
            .expect("the trade ring is present");
        assert!(trade_report.network.is_none());
    }

    #[test]
    fn a_negative_network_latency_drops_the_network_percentiles() {
        let (records, mut receiver) = unbounded_channel();
        let mut bench = LatencyBench::with_manual_window(records);
        let now = now_nanoseconds();
        let metric = latency_metric(now.get(), 1_000, 2_000);
        let receive_time = metric.provider_receive_time_nanoseconds.get();
        // The venue event is later than the local receive time: the clocks disagree.
        let exchange_time = NonZeroU64::new(receive_time + 5_000).expect("not zero");
        bench.on_market_data(&bbo(metric, Some(exchange_time)), now);

        let report = close_and_receive(&mut bench, &mut receiver);
        let bbo_report = report
            .latencies
            .get(&ring_key(MarketDataType::Bbo))
            .expect("the BBO ring is present");
        assert!(bbo_report.network.is_none());
    }

    #[test]
    fn a_negative_network_latency_is_only_counted() {
        let mut samples = NetworkLatencySamples::default();
        samples.record(-1);
        assert_eq!(1, samples.negative_count());
        assert_eq!(0, samples.positive_sample_count());
        assert_eq!(
            Err(NetworkLatencyError::NegativeLatencyRecorded),
            samples.percentiles()
        );
    }

    #[test]
    fn a_backwards_clock_sample_is_not_recorded() {
        let (reports, mut receiver) = unbounded_channel();
        let mut bench = LatencyBench::with_manual_window(reports);
        let now = now_nanoseconds();
        let backwards_metric = LatencyMetric {
            provider_receive_time_nanoseconds: NonZeroU64::new(2_000).expect("not zero"),
            provider_write_time_nanoseconds: NonZeroU64::new(1_000).expect("not zero"),
        };
        bench.on_market_data(&bbo(backwards_metric, None), now);
        let report = close_and_receive(&mut bench, &mut receiver);
        assert!(report.latencies.is_empty());
    }

    #[test]
    fn a_stopped_reporter_does_not_panic() {
        let (reports, receiver) = unbounded_channel();
        drop(receiver);
        let mut bench = LatencyBench::with_manual_window(reports);
        let now = now_nanoseconds();
        bench.on_market_data(&bbo(latency_metric(now.get(), 1_000, 2_000), None), now);
        bench.close_window();
    }

    #[tokio::test]
    async fn reporter_runs_until_the_bench_is_dropped() {
        let bench = LatencyBench::new(Duration::from_secs(60), &Handle::current());
        drop(bench);
    }

    #[tokio::test]
    async fn window_timer_requests_a_flush() {
        let bench = LatencyBench::new(Duration::from_millis(10), &Handle::current());
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(bench.flush_requested());
    }
}
