//! A deliberately small, standalone Binance BTCUSDT perpetual BBO latency probe.
//!
//! It reuses `layline::websocket::TimestampedTcpStream` (sharing the exact same `SO_TIMESTAMPING`
//! kernel-timestamp path as `market_data_provider`) without the provider's shared-memory ring,
//! serialization or strategy layers, so its numbers are a lower bound for what the provider adds.
//! `provider` ends when parsing finishes; `queue` therefore only contains head-of-line waiting
//! behind earlier frames, never a post-parse publish queue.

use std::num::NonZeroU64;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use futures::{SinkExt, StreamExt};
use hdrhistogram::Histogram;
use serde::Deserialize;
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, client_async_tls_with_config};
use tracing::{debug, info, warn};

use layline::logging::init_tracing;
use layline::time::get_monotonic_timestamp_nanoseconds;
use layline::websocket::{ReadTimestamps, TimestampedTcpStream};

/// BTCUSDT perpetual `bookTicker` on the public futures stream that the provider also uses.
const URL: &str = "wss://fstream.binance.com/public/stream";
const HOST: &str = "fstream.binance.com";
const PORT: u16 = 443;
/// The one stream this baseline subscribes to. The provider wraps its futures streams in this
/// envelope (`stream` + `data`) even for a single subscription.
const SUBSCRIBE: &str = r#"{"method":"SUBSCRIBE","params":["btcusdt@bookTicker"],"id":1}"#;
const REPORT_INTERVAL: Duration = Duration::from_secs(10);
const RECONNECT_DELAY: Duration = Duration::from_secs(1);
const HISTOGRAM_LOWEST_NANOSECONDS: u64 = 1;
const HISTOGRAM_HIGHEST_NANOSECONDS: u64 = 10_000_000_000;
const HISTOGRAM_SIGNIFICANT_FIGURES: u8 = 3;
const NANOSECONDS_PER_MICROSECOND: f64 = 1_000.0;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let _guard = init_tracing();
    let mut stats = Stats::new();
    let mut last_report = Instant::now();
    let url = URL;
    let report_interval = REPORT_INTERVAL;
    info!(
        "BTCUSDT perpetual BBO baseline: {url}; provider ends at parsed (no serialization or ring), so queue is head-of-line only; report every {report_interval:?} in µs"
    );

    loop {
        if let Err(error) = run_connection(&mut stats, &mut last_report).await {
            warn!("connection failed: {error:#}");
        }
        tokio::time::sleep(RECONNECT_DELAY).await;
    }
}

async fn connect() -> Result<WebSocketStream<MaybeTlsStream<TimestampedTcpStream>>> {
    let request = URL
        .into_client_request()
        .context("building the Binance websocket request")?;
    let tcp_stream = TcpStream::connect((HOST, PORT))
        .await
        .context("connecting to Binance")?;
    tcp_stream
        .set_nodelay(true)
        .context("enabling TCP_NODELAY")?;
    let transport =
        TimestampedTcpStream::new(tcp_stream).context("enabling kernel receive timestamps")?;
    let (mut stream, response) = client_async_tls_with_config(request, transport, None, None)
        .await
        .context("TLS/WebSocket handshake with Binance")?;
    let url = URL;
    let status = response.status();
    info!("connected to {url}, status {status}");
    stream
        .send(Message::text(SUBSCRIBE))
        .await
        .context("sending the bookTicker subscription")?;
    Ok(stream)
}

async fn run_connection(stats: &mut Stats, last_report: &mut Instant) -> Result<()> {
    let mut stream = connect().await?;
    *last_report = Instant::now();

    loop {
        let receive_call_start_time_nanoseconds = get_monotonic_timestamp_nanoseconds();
        let frame_option = stream.next().await;
        let tls_decoded_time_nanoseconds = get_monotonic_timestamp_nanoseconds();
        let frame = match frame_option {
            Some(Ok(frame)) => frame,
            Some(Err(error)) => return Err(error).context("reading from Binance"),
            None => bail!("Binance closed the WebSocket"),
        };

        match frame {
            Message::Text(text) => {
                let ReadTimestamps {
                    kernel_receive_time_nanoseconds,
                    user_space_receive_time_nanoseconds,
                    ..
                } = stream.get_ref().get_ref().last_read();
                let Ok(book) = parse_book_ticker(text.as_str()) else {
                    debug!("ignoring a non-BBO text frame");
                    continue;
                };
                let _ = (
                    book.bid_price,
                    book.bid_quantity,
                    book.ask_price,
                    book.ask_quantity,
                );
                let parsed_time_nanoseconds = get_monotonic_timestamp_nanoseconds();
                let sample = Sample::from_timestamps(
                    kernel_receive_time_nanoseconds,
                    user_space_receive_time_nanoseconds,
                    receive_call_start_time_nanoseconds,
                    tls_decoded_time_nanoseconds,
                    parsed_time_nanoseconds,
                );
                stats.record(sample);
                if last_report.elapsed() >= REPORT_INTERVAL {
                    stats.report_and_clear();
                    *last_report = Instant::now();
                }
            }
            Message::Ping(payload) => {
                stream
                    .send(Message::Pong(payload))
                    .await
                    .context("sending a Pong")?;
            }
            Message::Close(_) => bail!("Binance closed the WebSocket"),
            Message::Binary(_) | Message::Pong(_) | Message::Frame(_) => {}
        }
    }
}

/// A futures BBO message wrapper. The subscription response has no `data` and is ignored as a
/// non-BBO frame.
#[derive(Deserialize)]
#[serde(bound(deserialize = "'de: 'a"))]
struct StreamMessage<'a> {
    data: BookTicker<'a>,
}

#[derive(Deserialize)]
struct BookTicker<'a> {
    #[serde(rename = "b")]
    bid_price: &'a str,
    #[serde(rename = "B")]
    bid_quantity: &'a str,
    #[serde(rename = "a")]
    ask_price: &'a str,
    #[serde(rename = "A")]
    ask_quantity: &'a str,
}

fn parse_book_ticker(text: &str) -> Result<BookTicker<'_>> {
    let message: StreamMessage<'_> = serde_json::from_str(text)?;
    Ok(message.data)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Sample {
    provider_nanoseconds: u64,
    wait_nanoseconds: u64,
    decode_nanoseconds: u64,
    parse_nanoseconds: u64,
    queue_nanoseconds: u64,
}

impl Sample {
    fn from_timestamps(
        kernel_receive_time_nanoseconds: NonZeroU64,
        user_space_receive_time_nanoseconds: NonZeroU64,
        receive_call_start_time_nanoseconds: NonZeroU64,
        tls_decoded_time_nanoseconds: NonZeroU64,
        parsed_time_nanoseconds: NonZeroU64,
    ) -> Self {
        let decode_start_time_nanoseconds =
            receive_call_start_time_nanoseconds.max(user_space_receive_time_nanoseconds);
        Self {
            provider_nanoseconds: parsed_time_nanoseconds
                .get()
                .saturating_sub(kernel_receive_time_nanoseconds.get()),
            wait_nanoseconds: user_space_receive_time_nanoseconds
                .get()
                .saturating_sub(kernel_receive_time_nanoseconds.get()),
            decode_nanoseconds: tls_decoded_time_nanoseconds
                .get()
                .saturating_sub(decode_start_time_nanoseconds.get()),
            parse_nanoseconds: parsed_time_nanoseconds
                .get()
                .saturating_sub(tls_decoded_time_nanoseconds.get()),
            queue_nanoseconds: decode_start_time_nanoseconds
                .get()
                .saturating_sub(user_space_receive_time_nanoseconds.get()),
        }
    }
}

fn histogram() -> Histogram<u64> {
    Histogram::new_with_bounds(
        HISTOGRAM_LOWEST_NANOSECONDS,
        HISTOGRAM_HIGHEST_NANOSECONDS,
        HISTOGRAM_SIGNIFICANT_FIGURES,
    )
    .expect("the histogram bounds and significant figures are valid")
}

struct Stats {
    provider_nanoseconds: Histogram<u64>,
    wait_nanoseconds: Histogram<u64>,
    decode_nanoseconds: Histogram<u64>,
    parse_nanoseconds: Histogram<u64>,
    queue_nanoseconds: Histogram<u64>,
    sample_count: u64,
}

impl Stats {
    fn new() -> Self {
        Self {
            provider_nanoseconds: histogram(),
            wait_nanoseconds: histogram(),
            decode_nanoseconds: histogram(),
            parse_nanoseconds: histogram(),
            queue_nanoseconds: histogram(),
            sample_count: 0,
        }
    }

    fn record(&mut self, sample: Sample) {
        self.provider_nanoseconds
            .saturating_record(sample.provider_nanoseconds);
        self.wait_nanoseconds
            .saturating_record(sample.wait_nanoseconds);
        self.decode_nanoseconds
            .saturating_record(sample.decode_nanoseconds);
        self.parse_nanoseconds
            .saturating_record(sample.parse_nanoseconds);
        self.queue_nanoseconds
            .saturating_record(sample.queue_nanoseconds);
        self.sample_count += 1;
    }

    fn report_and_clear(&mut self) {
        if self.sample_count == 0 {
            return;
        }
        let sample_count = self.sample_count;
        let provider = format_percentiles(&self.provider_nanoseconds);
        let wait = format_percentiles(&self.wait_nanoseconds);
        let decode = format_percentiles(&self.decode_nanoseconds);
        let parse = format_percentiles(&self.parse_nanoseconds);
        let queue = format_percentiles(&self.queue_nanoseconds);
        info!(
            "baseline n={sample_count} | provider {provider} | wait {wait} | decode {decode} | parse {parse} | queue {queue}"
        );
        self.sample_count = 0;
        self.provider_nanoseconds.clear();
        self.wait_nanoseconds.clear();
        self.decode_nanoseconds.clear();
        self.parse_nanoseconds.clear();
        self.queue_nanoseconds.clear();
    }
}

fn format_percentiles(samples_nanoseconds: &Histogram<u64>) -> String {
    let p50 = microseconds(samples_nanoseconds.value_at_quantile(0.5));
    let p90 = microseconds(samples_nanoseconds.value_at_quantile(0.9));
    let p99 = microseconds(samples_nanoseconds.value_at_quantile(0.99));
    let p999 = microseconds(samples_nanoseconds.value_at_quantile(0.999));
    let max = microseconds(samples_nanoseconds.max());
    format!("{p50:.2}/{p90:.2}/{p99:.2}/{p999:.2}/{max:.2}")
}

fn microseconds(nanoseconds: u64) -> f64 {
    nanoseconds as f64 / NANOSECONDS_PER_MICROSECOND
}

#[cfg(test)]
mod tests {
    use super::*;

    fn time(nanoseconds: u64) -> NonZeroU64 {
        NonZeroU64::new(nanoseconds).expect("test timestamps are non-zero")
    }

    #[test]
    fn parses_a_wrapped_book_ticker() {
        let text = r#"{"stream":"btcusdt@bookTicker","data":{"e":"bookTicker","u":1,"s":"BTCUSDT","b":"100.00","B":"1.00","a":"101.00","A":"2.00","T":1,"E":2}}"#;
        let book = parse_book_ticker(text).expect("a bookTicker is expected to parse");
        assert_eq!(book.bid_price, "100.00");
        assert_eq!(book.bid_quantity, "1.00");
        assert_eq!(book.ask_price, "101.00");
        assert_eq!(book.ask_quantity, "2.00");
    }

    #[test]
    fn computes_the_provider_phases() {
        let sample = Sample::from_timestamps(
            time(1_000),
            time(2_000),
            time(2_500),
            time(3_000),
            time(4_000),
        );
        assert_eq!(
            sample,
            Sample {
                provider_nanoseconds: 3_000,
                wait_nanoseconds: 1_000,
                decode_nanoseconds: 500,
                parse_nanoseconds: 1_000,
                queue_nanoseconds: 500,
            }
        );
    }

    #[test]
    fn decode_start_uses_the_read_time_when_the_call_started_first() {
        let sample = Sample::from_timestamps(
            time(1_000),
            time(2_000),
            time(1_500),
            time(3_000),
            time(4_000),
        );
        assert_eq!(sample.queue_nanoseconds, 0);
        assert_eq!(sample.decode_nanoseconds, 1_000);
    }

    #[test]
    fn percentiles_are_formatted_in_microseconds() {
        let mut samples = histogram();
        for value in [1_000, 2_000, 3_000] {
            samples.saturating_record(value);
        }
        assert_eq!("2.00/3.00/3.00/3.00/3.00", format_percentiles(&samples));
    }
}
