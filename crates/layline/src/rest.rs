//! Rate-limited HTTP for exchange REST APIs.

use std::fmt;
use std::sync::Arc;

use reqwest::{Response, StatusCode};
use tokio::time::{Instant as TokioInstant, sleep_until};
use tracing::error;
use url::Url;

use crate::http::REQUEST_TIMEOUT;
use crate::rate_limit::{RateLimiter, RequestWeight};

/// A venue host; the key of one rate limit bucket.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Host(&'static str);

impl Host {
    pub const fn new(name: &'static str) -> Self {
        Self(name)
    }
}

impl fmt::Display for Host {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.0)
    }
}

/// One host's budget and the limiter that enforces it.
pub struct HostBudget<L> {
    pub host: Host,
    pub limiter: L,
}

/// Sends requests after spending the host's budget.
///
/// A 429 means the limiter's accounting is wrong, so it is a bug, not something to wait out:
/// the request panics and the process exits to be debugged.
///
/// Cloning is cheap and shares the budgets: every clone spends the same host limits.
pub struct RestClient<L: RateLimiter> {
    http: reqwest::Client,
    hosts: Arc<Vec<(Host, L)>>,
}

impl<L: RateLimiter> Clone for RestClient<L> {
    fn clone(&self) -> Self {
        Self {
            http: self.http.clone(),
            hosts: Arc::clone(&self.hosts),
        }
    }
}

impl<L: RateLimiter> RestClient<L> {
    pub fn new(budgets: Vec<HostBudget<L>>) -> Self {
        let http = reqwest::Client::builder()
            .timeout(REQUEST_TIMEOUT)
            .build()
            .expect("a reqwest client with a timeout always builds");
        let hosts = budgets
            .into_iter()
            .map(|budget| (budget.host, budget.limiter))
            .collect();
        Self {
            http,
            hosts: Arc::new(hosts),
        }
    }

    /// Waits for `host`'s budget, then sends the request.
    pub async fn get(
        &self,
        host: Host,
        weight: RequestWeight,
        url: &Url,
    ) -> reqwest::Result<Response> {
        wait_for_budget(self.limiter(host), weight).await;
        let response = self.http.get(url.clone()).send().await?;
        let status = response.status();
        if is_rate_limit_refusal(status) {
            error!("{host} answered {status}, which the rate limiter should have prevented: {url}");
            panic!("{host} answered {status}, which the rate limiter should have prevented");
        }
        Ok(response)
    }

    // In the future, there might be a post, delete function as well.
    // we leave it to future impl as not required now.

    fn limiter(&self, host: Host) -> &L {
        self.hosts
            .iter()
            .find(|(configured, _)| *configured == host)
            .map(|(_, limiter)| limiter)
            .expect("every REST host is configured at startup")
    }
}

async fn wait_for_budget<L: RateLimiter>(limiter: &L, weight: RequestWeight) {
    while let Err(until) = limiter.try_acquire_at(TokioInstant::now().into_std(), weight) {
        sleep_until(TokioInstant::from_std(until)).await;
    }
}

fn is_rate_limit_refusal(status: StatusCode) -> bool {
    status == StatusCode::TOO_MANY_REQUESTS || status == StatusCode::IM_A_TEAPOT
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::time::advance;

    use super::*;
    use crate::rate_limit::{FixedWindow, RequestWeight, SlidingWindow};

    fn weight(value: u32) -> RequestWeight {
        RequestWeight::new(value).expect("the test value is not zero")
    }

    fn host() -> Host {
        Host::new("test.example")
    }

    fn client() -> RestClient<FixedWindow> {
        RestClient::new(vec![HostBudget {
            host: host(),
            limiter: FixedWindow::new(weight(100), Duration::from_secs(60)),
        }])
    }

    /// Answers one request with `response` and returns the URL of the listener.
    async fn serve_once(response: &'static str) -> String {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("binding a local listener is expected to work");
        let address = listener
            .local_addr()
            .expect("a bound listener has an address");
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("one connection");
            let mut request = [0; 1024];
            let _ = socket.read(&mut request).await.expect("a request arrives");
            socket
                .write_all(response.as_bytes())
                .await
                .expect("the response is written");
        });
        format!("http://{address}/")
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_waits_until_the_window_allows_it() {
        let limiter = Arc::new(SlidingWindow::new(weight(100), Duration::from_secs(60)));
        // The documented capacity is 100, so 95 weight fits and the next 5 wait for the window.
        wait_for_budget(limiter.as_ref(), weight(94)).await;
        wait_for_budget(limiter.as_ref(), weight(1)).await;

        let waiting = {
            let limiter = limiter.clone();
            tokio::spawn(async move { wait_for_budget(limiter.as_ref(), weight(5)).await })
        };
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished());

        advance(Duration::from_secs(60)).await;
        waiting.await.expect("the task does not panic");
    }

    #[test]
    fn a_rate_limit_refusal_is_told_apart() {
        assert!(!is_rate_limit_refusal(StatusCode::OK));
        assert!(is_rate_limit_refusal(StatusCode::TOO_MANY_REQUESTS));
        assert!(is_rate_limit_refusal(StatusCode::IM_A_TEAPOT));
    }

    #[tokio::test]
    async fn a_response_is_returned() {
        let url = Url::parse(&serve_once("HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n").await)
            .expect("the test URL is valid");
        let response = client()
            .get(host(), weight(1), &url)
            .await
            .expect("the request is sent");
        assert_eq!(StatusCode::OK, response.status());
    }

    #[tokio::test]
    #[should_panic(expected = "which the rate limiter should have prevented")]
    async fn a_429_is_a_bug() {
        let url = Url::parse(
            &serve_once("HTTP/1.1 429 Too Many Requests\r\ncontent-length: 0\r\n\r\n").await,
        )
        .expect("the test URL is valid");
        let _ = client().get(host(), weight(1), &url).await;
    }

    #[test]
    #[should_panic(expected = "every REST host is configured at startup")]
    fn an_unconfigured_host_is_a_bug() {
        RestClient::<FixedWindow>::new(Vec::new()).limiter(host());
    }
}
