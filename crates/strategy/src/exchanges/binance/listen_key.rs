//! Binance USDⓈ-M listenKey creation and renewal for the futures user data stream.

use std::future::Future;

use anyhow::{Context, Result, bail};
use reqwest::Client;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use secrecy::{ExposeSecret, SecretString};
use serde::Deserialize;
use tracing::info;

use layline::http::REQUEST_TIMEOUT;

// AI TODO: mdp中有一个connected APIs, 里面为用到的每一个API端点, 都有它的链接, 简洁, 文档链接, 我觉得那个非常好, 非常方便我们快速查询当前实现里都连接了什么端点, 请
// 把ConnectedAPI放到layline中, 并且在这里也使用它们吧. 记得, strategy也是需要一个本地http server的, 暂时只实现/info endpoint和/connected apis就好了
// info里面包含git commit hash, strategy name, demo, server_time (in UTC), 和build是否为release
const FUTURES_REST_LIVE: &str = "https://fapi.binance.com";
const FUTURES_REST_DEMO: &str = "https://demo-fapi.binance.com";
const LISTEN_KEY_PATH: &str = "/fapi/v1/listenKey";
const API_KEY_HEADER_NAME: &str = "x-mbx-apikey";

/// Creates and renews the futures listenKey used by the private user data stream.
pub(super) trait ListenKeySource: Send + Sync {
    fn create(&self, api_key: &SecretString) -> impl Future<Output = Result<SecretString>> + Send;

    fn renew(&self, api_key: &SecretString) -> impl Future<Output = Result<()>> + Send;
}

pub(super) struct HttpListenKeySource {
    client: Client,
    // AI TODO: 这里rest base的类型还是用Url吧, 这样读起来更清晰.
    rest_base: &'static str,
}

impl HttpListenKeySource {
    pub(super) fn new(demo: bool) -> Self {
        Self {
            client: Client::new(),
            rest_base: if demo {
                FUTURES_REST_DEMO
            } else {
                FUTURES_REST_LIVE
            },
        }
    }

    fn url(&self) -> String {
        let rest_base = self.rest_base;
        format!("{rest_base}{LISTEN_KEY_PATH}")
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
            .post(self.url())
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
            .put(self.url())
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
    fn rest_base_follows_demo() {
        assert_eq!(FUTURES_REST_DEMO, HttpListenKeySource::new(true).rest_base);
        assert_eq!(FUTURES_REST_LIVE, HttpListenKeySource::new(false).rest_base);
    }
}
