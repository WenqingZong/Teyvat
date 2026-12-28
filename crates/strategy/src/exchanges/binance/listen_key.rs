//! Binance USDⓈ-M listenKey creation and renewal for the futures user data stream.

use std::future::Future;

use anyhow::{Context, Result, bail};
use reqwest::Client;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use secrecy::{ExposeSecret, SecretString};
use serde::Deserialize;
use tracing::info;
use url::Url;

use super::endpoint::{FUTURES_LISTEN_KEY_DEMO, FUTURES_LISTEN_KEY_LIVE};
use layline::http::REQUEST_TIMEOUT;

const API_KEY_HEADER_NAME: &str = "x-mbx-apikey";

/// Creates and renews the futures listenKey used by the private user data stream.
pub(super) trait ListenKeySource: Send + Sync {
    fn create(&self, api_key: &SecretString) -> impl Future<Output = Result<SecretString>> + Send;

    fn renew(&self, api_key: &SecretString) -> impl Future<Output = Result<()>> + Send;
}

pub(super) struct HttpListenKeySource {
    client: Client,
    listen_key_url: Url,
}

impl HttpListenKeySource {
    pub(super) fn new(demo: bool) -> Self {
        let listen_key_url = if demo {
            FUTURES_LISTEN_KEY_DEMO
        } else {
            FUTURES_LISTEN_KEY_LIVE
        };
        Self::with_url(
            Client::new(),
            Url::parse(listen_key_url).expect("the hard-coded Binance listenKey URL is valid"),
        )
    }

    pub(super) fn with_url(client: Client, listen_key_url: Url) -> Self {
        Self {
            client,
            listen_key_url,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ListenKeyResponse {
    listen_key: String,
}

impl ListenKeySource for HttpListenKeySource {
    async fn create(&self, api_key: &SecretString) -> Result<SecretString> {
        let response = self
            .client
            .post(self.listen_key_url.clone())
            .headers(api_key_headers(api_key)?)
            .timeout(REQUEST_TIMEOUT)
            .send()
            .await
            .context("failed to create the Binance futures listenKey")?;
        let status = response.status();
        if !status.is_success() {
            bail!("Binance refused to create the futures listenKey: {status}");
        }
        let response: ListenKeyResponse = response
            .json()
            .await
            .context("cannot read the Binance futures listenKey response")?;
        info!("created Binance futures listenKey");
        Ok(SecretString::from(response.listen_key))
    }

    async fn renew(&self, api_key: &SecretString) -> Result<()> {
        let response = self
            .client
            .put(self.listen_key_url.clone())
            .headers(api_key_headers(api_key)?)
            .timeout(REQUEST_TIMEOUT)
            .send()
            .await
            .context("failed to renew the Binance futures listenKey")?;
        let status = response.status();
        if !status.is_success() {
            bail!("Binance refused to renew the futures listenKey: {status}");
        }
        info!("renewed Binance futures listenKey");
        Ok(())
    }
}

fn api_key_headers(api_key: &SecretString) -> Result<HeaderMap> {
    let mut value = HeaderValue::from_str(api_key.expose_secret())
        .context("invalid Binance API key header value")?;
    value.set_sensitive(true);
    let mut headers = HeaderMap::new();
    headers.insert(HeaderName::from_static(API_KEY_HEADER_NAME), value);
    Ok(headers)
}

#[cfg(test)]
mod tests {
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;
    use std::thread::spawn as spawn_thread;

    use secrecy::ExposeSecret;

    use super::*;

    fn answer_once(listener: &TcpListener, status_line: &str, body: &str) -> String {
        let (mut stream, _) = listener.accept().expect("accept succeeds");
        let mut reader = BufReader::new(&stream);
        let mut request_line = String::new();
        reader
            .read_line(&mut request_line)
            .expect("request line is readable");
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).expect("header is readable");
            if line.trim().is_empty() {
                break;
            }
        }
        let content_length = body.len();
        write!(
            stream,
            "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {content_length}\r\nConnection: close\r\n\r\n{body}"
        )
        .expect("writing HTTP response succeeds");
        request_line
    }

    #[test]
    fn api_key_header_is_sensitive_and_url_follows_demo() {
        let headers = api_key_headers(&SecretString::from("dummy-key".to_owned()))
            .expect("the header is valid");
        let value = headers
            .get(HeaderName::from_static(API_KEY_HEADER_NAME))
            .expect("the API key header is set");
        assert!(value.is_sensitive());
        assert_eq!("dummy-key", value.to_str().expect("the header is ASCII"));

        assert_eq!(
            FUTURES_LISTEN_KEY_DEMO,
            HttpListenKeySource::new(true).listen_key_url.as_str()
        );
        assert_eq!(
            FUTURES_LISTEN_KEY_LIVE,
            HttpListenKeySource::new(false).listen_key_url.as_str()
        );
    }

    #[tokio::test]
    async fn create_and_renew_talk_to_http_endpoint_and_report_refusals() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind succeeds");
        let address = listener.local_addr().expect("local address exists");
        let server = spawn_thread(move || {
            let first = answer_once(&listener, "200 OK", r#"{"listenKey":"lk-123"}"#);
            let second = answer_once(&listener, "200 OK", "{}");
            let third = answer_once(&listener, "401 Unauthorized", "{}");
            let fourth = answer_once(&listener, "500 Internal Server Error", "{}");
            (first, second, third, fourth)
        });

        let client = Client::builder().no_proxy().build().expect("client builds");
        let url = Url::parse(&format!("http://{address}/fapi/v1/listenKey")).expect("valid url");
        let source = HttpListenKeySource::with_url(client, url);
        let api_key = SecretString::from("test-key".to_owned());

        let created = source.create(&api_key).await.expect("create succeeds");
        assert_eq!("lk-123", created.expose_secret());
        source.renew(&api_key).await.expect("renew succeeds");
        assert!(source.create(&api_key).await.is_err());
        assert!(source.renew(&api_key).await.is_err());

        let (first, second, _, _) = server.join().expect("server thread exits cleanly");
        assert!(first.starts_with("POST /fapi/v1/listenKey"));
        assert!(second.starts_with("PUT /fapi/v1/listenKey"));
    }
}
