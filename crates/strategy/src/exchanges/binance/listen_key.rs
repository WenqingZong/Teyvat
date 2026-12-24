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
        Self {
            client: Client::new(),
            listen_key_url: Url::parse(listen_key_url)
                .expect("the hard-coded Binance listenKey URL is valid"),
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
    use super::*;

    #[test]
    fn api_key_header_is_sensitive() {
        let headers = api_key_headers(&SecretString::from("dummy-key".to_owned()))
            .expect("the header is valid");
        let value = headers
            .get(HeaderName::from_static(API_KEY_HEADER_NAME))
            .expect("the API key header is set");
        assert!(value.is_sensitive());
        assert_eq!("dummy-key", value.to_str().expect("the header is ASCII"));
    }

    #[test]
    fn listen_key_url_follows_demo() {
        assert_eq!(
            FUTURES_LISTEN_KEY_DEMO,
            HttpListenKeySource::new(true).listen_key_url.as_str()
        );
        assert_eq!(
            FUTURES_LISTEN_KEY_LIVE,
            HttpListenKeySource::new(false).listen_key_url.as_str()
        );
    }
}
