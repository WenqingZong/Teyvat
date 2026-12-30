//! The strategy-side client for the provider's `/k_line_history` endpoint. It is independent of
//! `ProviderSession`: history does not change subscriptions or rings, and a strategy may fetch it
//! while its subscription is already running.

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::time::Duration;

use anyhow::{Result, bail};
use reqwest::{Client, StatusCode};
use tokio::time::sleep;
use tracing::warn;
use url::Url;

use layline::backoff::exponential_backoff;
use layline::http::{INITIAL_RETRY_DELAY, MAX_RETRY_DELAY, REQUEST_TIMEOUT};
use layline::provider_api::{KLINE_HISTORY_PATH, KlineHistoryRequest, KlineHistoryResponse};
use layline::time::{get_current_timestamp_nanoseconds, get_monotonic_timestamp_nanoseconds};
use layline::types::{Instrument, Kline, LatencyMetric};

/// How many instruments one request carries. The provider still fetches their venue histories
/// concurrently; this bounds one response the strategy decodes at once.
const KLINE_HISTORY_BATCH_SIZE: usize = 20;
const KLINE_HISTORY_TIMEOUT: Duration = Duration::from_secs(120);

/// K line histories by instrument, oldest first per instrument.
pub type KlineHistories = HashMap<Instrument, Result<Vec<Kline>, String>>;

/// Fetches completed k line history for a strategy without involving its subscription.
pub struct KlineHistoryClient {
    client: Client,
    base_url: Url,
    demo: bool,
}

impl KlineHistoryClient {
    pub fn new(provider_address: SocketAddr, demo: bool) -> Result<Self> {
        Ok(Self {
            client: Client::builder().timeout(REQUEST_TIMEOUT).build()?,
            base_url: Url::parse(&format!("http://{provider_address}"))?,
            demo,
        })
    }

    /// Fetches the history of every instrument, oldest first. Instruments are sent in batches so one
    /// response stays small. Each instrument carries its own venue failure; only a refused or
    /// unreachable history request fails the whole call.
    pub async fn fetch(&self, instruments: &HashSet<Instrument>) -> Result<KlineHistories> {
        assert!(
            !instruments.is_empty(),
            "fetching k line history for no instruments is a bug"
        );
        let mut instruments: Vec<Instrument> = instruments.iter().copied().collect();
        instruments.sort_by_cached_key(|instrument| instrument.to_string());
        let mut results = HashMap::new();
        // Batches are sequential here; the provider's HISTORY_FETCH_CONCURRENCY is the only limit
        // on how many venue requests run at once.
        for batch in instruments.chunks(KLINE_HISTORY_BATCH_SIZE) {
            let batch: HashSet<Instrument> = batch.iter().copied().collect();
            let response = self.post_with_retry(&batch).await?;
            let latency_metric = LatencyMetric::new_with_wall_time(
                get_current_timestamp_nanoseconds(),
                get_monotonic_timestamp_nanoseconds(),
            );
            for (instrument, result) in response.results {
                let klines = result.map(|bars| {
                    bars.into_iter()
                        .map(|bar| bar.into_kline(instrument, latency_metric))
                        .collect()
                });
                results.insert(instrument, klines);
            }
        }
        Ok(results)
    }

    fn url_of(&self, path: &str) -> Url {
        self.base_url
            .join(path)
            .expect("an absolute API path joins to any http URL")
    }

    /// Retries until the provider answers, unless it refuses the request itself.
    async fn post_with_retry(
        &self,
        instruments: &HashSet<Instrument>,
    ) -> Result<KlineHistoryResponse> {
        let mut failures = 0;
        loop {
            match self.post(instruments).await {
                Ok(response) => return Ok(response),
                Err(error) if error.is::<Refusal>() => return Err(error),
                Err(error) => {
                    failures += 1;
                    let delay = exponential_backoff(failures, INITIAL_RETRY_DELAY, MAX_RETRY_DELAY);
                    warn!("fetching k line history failed, retrying in {delay:?}: {error:#}");
                    sleep(delay).await;
                }
            }
        }
    }

    async fn post(&self, instruments: &HashSet<Instrument>) -> Result<KlineHistoryResponse> {
        let request = KlineHistoryRequest {
            demo: self.demo,
            instruments: instruments.clone(),
        };
        let response = self
            .client
            .post(self.url_of(KLINE_HISTORY_PATH))
            .timeout(KLINE_HISTORY_TIMEOUT)
            .json(&request)
            .send()
            .await?;
        let status = response.status();
        if !status.is_success() {
            let reason = response.text().await?;
            if status.is_client_error() {
                return Err(Refusal { status, reason }.into());
            }
            bail!("provider answered {status}: {reason}");
        }
        Ok(response.json().await?)
    }
}

/// A 4xx answer, such as a `demo` the provider does not serve: sending the request again cannot help.
#[derive(Debug, thiserror::Error)]
#[error("provider refused the k line history request with {status}: {reason}")]
struct Refusal {
    status: StatusCode,
    reason: String,
}

#[cfg(test)]
mod tests {
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::num::NonZeroU64;
    use std::sync::mpsc::{Sender, channel};
    use std::thread::spawn as spawn_thread;

    use tokio::task::spawn_blocking;

    use super::*;
    use layline::provider_api::KlineHistoryBar;
    use layline::testing::{test_instrument, test_kline};
    use layline::types::{Currency, Exchange, UnderlyingType};

    fn instrument() -> Instrument {
        test_instrument(
            Exchange::Binance,
            Currency::Btc,
            Currency::Usdt,
            UnderlyingType::Spot,
        )
    }

    fn read_request(stream: &TcpStream) -> (String, KlineHistoryRequest) {
        let mut reader = BufReader::new(stream);
        let mut request_line = String::new();
        reader
            .read_line(&mut request_line)
            .expect("read is expected to not fail");
        let path = request_line
            .split_whitespace()
            .nth(1)
            .expect("request line is expected to hold a path")
            .to_owned();
        let mut content_length = 0;
        loop {
            let mut header = String::new();
            reader
                .read_line(&mut header)
                .expect("read is expected to not fail");
            if header.trim().is_empty() {
                break;
            }
            if let Some((name, value)) = header.split_once(':')
                && name.eq_ignore_ascii_case("content-length")
            {
                content_length = value
                    .trim()
                    .parse()
                    .expect("content length is expected to be a number");
            }
        }
        let mut body = vec![0; content_length];
        reader
            .read_exact(&mut body)
            .expect("read is expected to not fail");
        let request = serde_json::from_slice(&body).expect("body is expected to be a request");
        (path, request)
    }

    fn answer(
        listener: &TcpListener,
        status_line: &str,
        body: &str,
        requests: &Sender<(String, KlineHistoryRequest)>,
    ) {
        let (stream, _) = listener.accept().expect("accept is expected to not fail");
        let (path, request) = read_request(&stream);
        let content_length = body.len();
        write!(
            &stream,
            "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {content_length}\r\nConnection: close\r\n\r\n{body}"
        )
        .expect("write is expected to not fail");
        requests
            .send((path, request))
            .expect("test receiver is expected to be alive");
    }

    #[tokio::test]
    async fn fetch_returns_each_instruments_history() {
        let before_wall = get_current_timestamp_nanoseconds();
        let before_monotonic = get_monotonic_timestamp_nanoseconds();
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind is expected to not fail");
        let address = listener
            .local_addr()
            .expect("local address is expected to be known");
        let kline = test_kline(
            instrument(),
            NonZeroU64::new(1_800_000_000_000_000_000).expect("not zero"),
        );
        let response = KlineHistoryResponse {
            results: HashMap::from([(instrument(), Ok(vec![KlineHistoryBar::from(&kline)]))]),
        };
        let body = serde_json::to_string(&response).expect("serialization is expected to not fail");
        let (requests, received) = channel();
        let provider = spawn_thread(move || {
            answer(&listener, "200 OK", &body, &requests);
        });

        let histories = KlineHistoryClient::new(address, true)
            .expect("the client is expected to build")
            .fetch(&HashSet::from([instrument()]))
            .await
            .expect("fetch is expected to not fail");
        let history = histories
            .get(&instrument())
            .expect("the requested instrument is present")
            .as_ref()
            .expect("its history succeeds");
        let after_monotonic = get_monotonic_timestamp_nanoseconds();
        let after_wall = get_current_timestamp_nanoseconds();
        assert_eq!(1, history.len());
        assert_eq!(
            kline.open_time_nanoseconds,
            history[0].open_time_nanoseconds
        );
        assert_eq!(
            kline.close_time_nanoseconds,
            history[0].close_time_nanoseconds
        );
        assert_eq!(kline.open_price, history[0].open_price);
        assert_eq!(kline.close_price, history[0].close_price);
        assert_eq!(kline.high_price, history[0].high_price);
        assert_eq!(kline.low_price, history[0].low_price);
        assert_eq!(kline.base_volume, history[0].base_volume);
        assert_eq!(kline.quote_volume, history[0].quote_volume);
        assert_eq!(None, history[0].exchange_time_nanoseconds);
        assert!(
            history[0]
                .latency_metric
                .kernel_receive_wall_time_nanoseconds
                >= before_wall
        );
        assert!(
            history[0]
                .latency_metric
                .kernel_receive_wall_time_nanoseconds
                <= after_wall
        );
        assert!(history[0].latency_metric.kernel_receive_time_nanoseconds >= before_monotonic);
        assert!(history[0].latency_metric.kernel_receive_time_nanoseconds <= after_monotonic);
        let (path, request) =
            spawn_blocking(move || received.recv().expect("a request is expected"))
                .await
                .expect("the receiving task is expected to not panic");
        assert_eq!(KLINE_HISTORY_PATH, path);
        assert_eq!(
            KlineHistoryRequest {
                demo: true,
                instruments: HashSet::from([instrument()]),
            },
            request
        );
        provider
            .join()
            .expect("provider thread is expected to not panic");
    }

    #[tokio::test]
    async fn fetch_retries_a_server_error() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind is expected to not fail");
        let address = listener
            .local_addr()
            .expect("local address is expected to be known");
        let response = KlineHistoryResponse {
            results: HashMap::from([(instrument(), Ok(Vec::new()))]),
        };
        let body = serde_json::to_string(&response).expect("serialization is expected to not fail");
        let (requests, _received) = channel();
        let provider = spawn_thread(move || {
            answer(&listener, "500 Internal Server Error", "busy", &requests);
            answer(&listener, "200 OK", &body, &requests);
        });

        let histories = KlineHistoryClient::new(address, false)
            .expect("the client is expected to build")
            .fetch(&HashSet::from([instrument()]))
            .await
            .expect("fetch is expected to succeed once the provider recovers");
        assert!(histories[&instrument()].is_ok());
        provider
            .join()
            .expect("provider thread is expected to not panic");
    }

    #[tokio::test]
    async fn fetch_does_not_retry_a_client_error() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind is expected to not fail");
        let address = listener
            .local_addr()
            .expect("local address is expected to be known");
        let (requests, _received) = channel();
        let provider = spawn_thread(move || {
            answer(
                &listener,
                "400 Bad Request",
                "provider serves demo data, not live",
                &requests,
            );
        });

        let error = KlineHistoryClient::new(address, false)
            .expect("the client is expected to build")
            .fetch(&HashSet::from([instrument()]))
            .await
            .expect_err("a refused request is expected to fail");
        assert!(error.is::<Refusal>(), "{error:#}");
        assert!(
            error
                .to_string()
                .contains("provider serves demo data, not live"),
            "{error:#}"
        );
        provider
            .join()
            .expect("provider thread is expected to not panic");
    }

    #[tokio::test]
    #[should_panic(expected = "fetching k line history for no instruments is a bug")]
    async fn fetch_without_instruments_is_a_bug() {
        let client = KlineHistoryClient::new(
            "127.0.0.1:1"
                .parse()
                .expect("the test address is a socket address"),
            false,
        )
        .expect("the client is expected to build");
        let _ = client.fetch(&HashSet::new()).await;
    }
}
