//! Small wrappers that make config structs print readably with `#[derive(Debug)]`.

use std::fmt::{Debug, Display, Formatter, Result as FormatResult};
use std::ops::Deref;

use serde::Deserialize;
use url::{Host, Url};

/// A URL that `Debug` prints as itself, so a config struct can derive `Debug` and still put the URL
/// on one line.
#[derive(Clone, Deserialize, PartialEq, Eq)]
#[serde(transparent)]
pub struct LogUrl(pub Url);

impl Debug for LogUrl {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FormatResult {
        Display::fmt(&self.0, formatter)
    }
}
impl Deref for LogUrl {
    type Target = Url;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl From<LogUrl> for Url {
    fn from(url: LogUrl) -> Self {
        url.0
    }
}

/// Encrypted schemes are always accepted. Plaintext transport is accepted in debug builds for
/// local verification, and in release builds only to loopback.
pub(crate) fn transport_is_acceptable(url: &Url, release_build: bool) -> bool {
    match url.scheme() {
        "https" | "wss" => true,
        "http" | "ws" => !release_build || is_loopback(url),
        _ => false,
    }
}

// AI TODO: 我觉得这个方法可以被删掉了, release模式下, 为什么需要支持loopback? 如果是release模式的mdp和strategy之间的沟通的话, 虽然确实是loopback的, 但是这时完全没必要调用transport_is_acceptable不就可以了? 写这份代码反而是平白无故增添diff
fn is_loopback(url: &Url) -> bool {
    match url.host() {
        Some(Host::Ipv4(address)) => address.is_loopback(),
        Some(Host::Ipv6(address)) => address.is_loopback(),
        Some(Host::Domain(domain)) => domain.eq_ignore_ascii_case("localhost"),
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const URL: &str = "https://phanes.example/celestia";

    #[test]
    fn debug_prints_the_url_on_one_line() {
        let url = LogUrl(Url::parse(URL).expect("the test url is valid"));
        assert_eq!(URL, format!("{url:?}"));
    }

    #[test]
    fn a_log_url_deserializes_from_a_string() {
        let url: LogUrl = toml::from_str(&format!("url = \"{URL}\""))
            .map(|table: UrlTable| table.url)
            .expect("the url parses");
        assert_eq!(URL, url.as_str());
    }

    #[test]
    fn plaintext_transport_is_refused_off_loopback_only_in_release() {
        let parse = |text: &str| Url::parse(text).expect("the test url is valid");
        assert!(transport_is_acceptable(
            &parse("https://phanes.example"),
            true
        ));
        assert!(transport_is_acceptable(
            &parse("wss://phanes.example/celestia"),
            true
        ));
        assert!(transport_is_acceptable(
            &parse("http://phanes.example"),
            false
        ));
        assert!(!transport_is_acceptable(
            &parse("http://phanes.example"),
            true
        ));
        assert!(transport_is_acceptable(
            &parse("http://127.0.0.1:8888"),
            true
        ));
        assert!(transport_is_acceptable(&parse("ws://localhost:8888"), true));
        assert!(!transport_is_acceptable(
            &parse("ftp://phanes.example"),
            false
        ));
    }

    #[derive(Deserialize)]
    struct UrlTable {
        url: LogUrl,
    }
}
