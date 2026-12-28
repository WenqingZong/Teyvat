//! A deliberately small, standalone Binance BTCUSDT perpetual BBO latency probe.
//!
//! It duplicates the minimum WebSocket and kernel-timestamp plumbing instead of using the
//! market-data provider, so its numbers are a lower bound for what the provider adds. It has no
//! shared-memory ring, serialization, strategy or exchange-time tracking. `provider` ends when
//! parsing finishes; `queue` therefore only contains head-of-line waiting behind earlier frames,
//! never a post-parse publish queue.

use std::io::{self, ErrorKind};
use std::mem::{size_of, zeroed};
use std::num::NonZeroU64;
use std::os::fd::AsRawFd;
use std::pin::Pin;
use std::ptr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context as TaskContext, Poll};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use futures::{SinkExt, StreamExt};
use hdrhistogram::Histogram;
use serde::Deserialize;
use tokio::io::{AsyncRead, AsyncWrite, Interest, ReadBuf};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, client_async_tls_with_config};
use tracing::{debug, info, warn};

use layline::logging::init_tracing;
use layline::time::get_current_timestamp_nanoseconds;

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

async fn connect() -> Result<(
    WebSocketStream<MaybeTlsStream<TimestampedTcpStream>>,
    Arc<TransportTimes>,
)> {
    let request = URL
        .into_client_request()
        .context("building the Binance websocket request")?;
    let tcp_stream = TcpStream::connect((HOST, PORT))
        .await
        .context("connecting to Binance")?;
    let times = Arc::new(TransportTimes::default());
    let transport = TimestampedTcpStream::new(tcp_stream, Arc::clone(&times))
        .context("enabling kernel receive timestamps")?;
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
    Ok((stream, times))
}

async fn run_connection(stats: &mut Stats, last_report: &mut Instant) -> Result<()> {
    let (mut stream, times) = connect().await?;
    *last_report = Instant::now();

    loop {
        let receive_call_start_time_nanoseconds = get_current_timestamp_nanoseconds();
        let frame_option = stream.next().await;
        let tls_decoded_time_nanoseconds = get_current_timestamp_nanoseconds();
        let frame = match frame_option {
            Some(Ok(frame)) => frame,
            Some(Err(error)) => return Err(error).context("reading from Binance"),
            None => bail!("Binance closed the WebSocket"),
        };

        match frame {
            Message::Text(text) => {
                let (kernel_receive_time_nanoseconds, user_space_receive_time_nanoseconds) =
                    times.latest();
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
                let parsed_time_nanoseconds = get_current_timestamp_nanoseconds();
                let Some(sample) = Sample::from_timestamps(
                    kernel_receive_time_nanoseconds,
                    user_space_receive_time_nanoseconds,
                    receive_call_start_time_nanoseconds,
                    tls_decoded_time_nanoseconds,
                    parsed_time_nanoseconds,
                ) else {
                    warn!("skipping a BBO sample because local timestamps went backwards");
                    continue;
                };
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
    ) -> Option<Self> {
        let decode_start_time_nanoseconds =
            receive_call_start_time_nanoseconds.max(user_space_receive_time_nanoseconds);
        let wait_nanoseconds = user_space_receive_time_nanoseconds
            .get()
            .checked_sub(kernel_receive_time_nanoseconds.get())?;
        let decode_nanoseconds = tls_decoded_time_nanoseconds
            .get()
            .checked_sub(decode_start_time_nanoseconds.get())?;
        let parse_nanoseconds = parsed_time_nanoseconds
            .get()
            .checked_sub(tls_decoded_time_nanoseconds.get())?;
        let queue_nanoseconds = decode_start_time_nanoseconds
            .get()
            .checked_sub(user_space_receive_time_nanoseconds.get())?;
        let provider_nanoseconds = parsed_time_nanoseconds
            .get()
            .checked_sub(kernel_receive_time_nanoseconds.get())?;
        Some(Self {
            provider_nanoseconds,
            wait_nanoseconds,
            decode_nanoseconds,
            parse_nanoseconds,
            queue_nanoseconds,
        })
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

/// The two timestamps of the most recent socket read: the kernel's software receive time and when
/// `recvmsg` returned the bytes to userspace.
#[derive(Default)]
struct TransportTimes {
    kernel_receive_time_nanoseconds: AtomicU64,
    user_space_receive_time_nanoseconds: AtomicU64,
}

impl TransportTimes {
    fn record(
        &self,
        kernel_receive_time_nanoseconds: NonZeroU64,
        user_space_receive_time_nanoseconds: NonZeroU64,
    ) {
        self.kernel_receive_time_nanoseconds
            .store(kernel_receive_time_nanoseconds.get(), Ordering::Release);
        self.user_space_receive_time_nanoseconds
            .store(user_space_receive_time_nanoseconds.get(), Ordering::Release);
    }

    fn latest(&self) -> (NonZeroU64, NonZeroU64) {
        let kernel_receive_time_nanoseconds = NonZeroU64::new(
            self.kernel_receive_time_nanoseconds.load(Ordering::Acquire),
        )
        .expect("a WebSocket message follows a socket read with a kernel receive timestamp");
        let user_space_receive_time_nanoseconds = NonZeroU64::new(
            self.user_space_receive_time_nanoseconds
                .load(Ordering::Acquire),
        )
        .expect("a WebSocket message follows a socket read");
        (
            kernel_receive_time_nanoseconds,
            user_space_receive_time_nanoseconds,
        )
    }
}

/// A TCP stream whose every successful read records the kernel receive timestamp and when
/// `recvmsg` returned the bytes to userspace.
struct TimestampedTcpStream {
    inner: TcpStream,
    times: Arc<TransportTimes>,
}

impl TimestampedTcpStream {
    fn new(inner: TcpStream, times: Arc<TransportTimes>) -> io::Result<Self> {
        enable_software_receive_timestamps(&inner)?;
        Ok(Self { inner, times })
    }
}

impl AsyncRead for TimestampedTcpStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        loop {
            match this.inner.poll_read_ready(cx) {
                Poll::Ready(Ok(())) => {}
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Pending => return Poll::Pending,
            }
            match this.inner.try_io(Interest::READABLE, || {
                recv_with_timestamp(&this.inner, &this.times, buf)
            }) {
                Ok(()) => return Poll::Ready(Ok(())),
                Err(error) if error.kind() == ErrorKind::WouldBlock => continue,
                Err(error) => return Poll::Ready(Err(error)),
            }
        }
    }
}

impl AsyncWrite for TimestampedTcpStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

fn recv_with_timestamp(
    stream: &TcpStream,
    times: &TransportTimes,
    buf: &mut ReadBuf<'_>,
) -> io::Result<()> {
    // The bytes `recvmsg` writes are initialized by the kernel; avoid zeroing the whole read buffer
    // first, which on the hot path would be a 128 KiB memset per socket read.
    let unfilled = unsafe { buf.unfilled_mut() };
    let mut iovec = libc::iovec {
        iov_base: unfilled.as_mut_ptr().cast(),
        iov_len: unfilled.len(),
    };
    let mut control = ControlBuffer::default();
    let mut message: libc::msghdr = unsafe { zeroed() };
    message.msg_iov = &mut iovec;
    message.msg_iovlen = 1;
    message.msg_control = control.bytes.as_mut_ptr().cast();
    message.msg_controllen = control.bytes.len();

    let received = loop {
        let result = unsafe { libc::recvmsg(stream.as_raw_fd(), &mut message, 0) };
        if result >= 0 {
            break result as usize;
        }
        let error = io::Error::last_os_error();
        if error.kind() == ErrorKind::Interrupted {
            continue;
        }
        return Err(error);
    };
    if received == 0 {
        return Ok(());
    }
    let user_space_receive_time_nanoseconds = get_current_timestamp_nanoseconds();
    let kernel_receive_time_nanoseconds = match software_receive_timestamp(
        &control.bytes[..message.msg_controllen],
    ) {
        Some(timestamp) => timestamp,
        None => {
            warn!(
                "missing SO_TIMESTAMPING software receive timestamp; using userspace receive time"
            );
            user_space_receive_time_nanoseconds
        }
    };
    times.record(
        kernel_receive_time_nanoseconds,
        user_space_receive_time_nanoseconds,
    );
    unsafe { buf.assume_init(received) };
    buf.advance(received);
    Ok(())
}

#[repr(C, align(8))]
struct ControlBuffer {
    bytes: [u8; 256],
}

impl Default for ControlBuffer {
    fn default() -> Self {
        Self { bytes: [0; 256] }
    }
}

fn software_receive_timestamp(control: &[u8]) -> Option<NonZeroU64> {
    let header_length = align_up(size_of::<libc::cmsghdr>());
    let mut offset = 0;
    while offset + size_of::<libc::cmsghdr>() <= control.len() {
        let header =
            unsafe { ptr::read_unaligned(control.as_ptr().add(offset).cast::<libc::cmsghdr>()) };
        let cmsg_length = header.cmsg_len;
        if cmsg_length < size_of::<libc::cmsghdr>() || cmsg_length > control.len() - offset {
            break;
        }
        if header.cmsg_level == libc::SOL_SOCKET
            && header.cmsg_type == libc::SCM_TIMESTAMPING
            && cmsg_length >= header_length + size_of::<[libc::timespec; 3]>()
        {
            let timestamps = unsafe {
                ptr::read_unaligned(
                    control
                        .as_ptr()
                        .add(offset + header_length)
                        .cast::<[libc::timespec; 3]>(),
                )
            };
            let seconds = i128::from(timestamps[0].tv_sec);
            let nanoseconds = i128::from(timestamps[0].tv_nsec);
            let total_nanoseconds = seconds
                .checked_mul(1_000_000_000)
                .and_then(|value| value.checked_add(nanoseconds));
            if let Some(total_nanoseconds) = total_nanoseconds
                && let Ok(total_nanoseconds) = u64::try_from(total_nanoseconds)
                && let Some(total_nanoseconds) = NonZeroU64::new(total_nanoseconds)
            {
                return Some(total_nanoseconds);
            }
        }
        offset += align_up(cmsg_length);
    }
    None
}

fn align_up(length: usize) -> usize {
    let alignment = size_of::<usize>();
    (length + alignment - 1) & !(alignment - 1)
}

fn enable_software_receive_timestamps(stream: &TcpStream) -> io::Result<()> {
    let flags =
        (libc::SOF_TIMESTAMPING_RX_SOFTWARE | libc::SOF_TIMESTAMPING_SOFTWARE) as libc::c_int;
    let result = unsafe {
        libc::setsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_TIMESTAMPING,
            (&flags as *const libc::c_int).cast(),
            size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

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
        )
        .expect("ordered timestamps produce a sample");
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
        )
        .expect("ordered timestamps produce a sample");
        assert_eq!(sample.queue_nanoseconds, 0);
        assert_eq!(sample.decode_nanoseconds, 1_000);
    }

    #[test]
    fn backwards_timestamps_are_not_recorded() {
        assert!(
            Sample::from_timestamps(
                time(2_000),
                time(1_000),
                time(2_000),
                time(3_000),
                time(4_000),
            )
            .is_none()
        );
    }

    #[test]
    fn percentiles_are_formatted_in_microseconds() {
        let mut samples = histogram();
        for value in [1_000, 2_000, 3_000] {
            samples.saturating_record(value);
        }
        assert_eq!("2.00/3.00/3.00/3.00/3.00", format_percentiles(&samples));
    }

    #[tokio::test]
    async fn the_kernel_timestamp_precedes_a_delayed_read() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("binding a local port is expected to not fail");
        let address = listener
            .local_addr()
            .expect("a bound listener has an address");
        let (client, accepted) = tokio::join!(TcpStream::connect(address), listener.accept());
        let client = client.expect("connecting is expected to not fail");
        let (mut server, _) = accepted.expect("the listener is expected to accept");
        let times = Arc::new(TransportTimes::default());
        let mut stream = TimestampedTcpStream::new(client, Arc::clone(&times))
            .expect("Linux enables software receive timestamps");
        // Allow Linux's asynchronous CONFIG_JUMP_LABEL static key for RX software timestamping to
        // flip on before sending the loopback packet.
        tokio::time::sleep(Duration::from_millis(50)).await;

        server
            .write_all(b"x")
            .await
            .expect("writing is expected to not fail");
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut byte = [0_u8; 1];
        stream
            .read_exact(&mut byte)
            .await
            .expect("reading is expected to not fail");

        let (kernel_receive_time_nanoseconds, user_space_receive_time_nanoseconds) = times.latest();
        assert!(kernel_receive_time_nanoseconds < user_space_receive_time_nanoseconds);
    }
}
