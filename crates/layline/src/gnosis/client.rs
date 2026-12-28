//! The client side's config of Gnosis: the `[gnosis_client]` table of every service that fetches
//! gnoses from Phanes, beside `celestia::client::CelestiaClientConfig`, the table of every
//! service that reports to Celestia.

use std::fmt::{Debug, Formatter, Result as FormatResult};
use std::future::Future;
use std::sync::Arc;

use anyhow::{Result, bail};
use reqwest::{Client, StatusCode};
use secrecy::{ExposeSecret, SecretBox};
use serde::Deserialize;
use url::Url;

use super::{GNOSIS_PATH, Gnosis, Initiator, Request, Response};
use crate::build::RELEASE_BUILD;
use crate::config::transport_is_acceptable;
use crate::http::REQUEST_TIMEOUT;
use crate::noise::{StaticKey, deserialize_key};
use crate::time::get_current_timestamp_nanoseconds;

/// The `[gnosis_client]` table of the config. Like Phanes itself, each service has its own key
/// pair. The client's public key is not needed: Noise derives it from the private key.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GnosisClientConfig {
    /// Phanes, as Cloudflare exposes it.
    pub url: Url,
    /// Base64 X25519 private key this client authenticates to Gnosis with.
    #[serde(deserialize_with = "deserialize_key")]
    pub client_gnosis_private_key: SecretBox<StaticKey>,
    /// Base64 X25519 public key of Phanes Gnosis.
    #[serde(deserialize_with = "deserialize_key")]
    pub phanes_gnosis_public_key: SecretBox<StaticKey>,
}

#[derive(Debug, thiserror::Error)]
pub enum GnosisUrlError {
    #[error("{0} is not an http(s) url")]
    UnsupportedScheme(Url),
    #[error("plaintext Gnosis url is not allowed off loopback in release builds: {0}")]
    UnencryptedPublicUrl(Url),
}

impl GnosisClientConfig {
    /// Debug builds accept plaintext URLs for local verification; release builds accept plaintext
    /// only to loopback.
    pub fn validate(&self) -> Result<(), GnosisUrlError> {
        if !matches!(self.url.scheme(), "http" | "https") {
            return Err(GnosisUrlError::UnsupportedScheme(self.url.clone()));
        }
        if !transport_is_acceptable(&self.url, RELEASE_BUILD) {
            return Err(GnosisUrlError::UnencryptedPublicUrl(self.url.clone()));
        }
        Ok(())
    }
}

/// The one HTTP round trip of Gnosis. Production uses `reqwest::Client`; tests substitute an
/// in-process implementation.
pub trait GnosisHttp: Send + Sync {
    fn post(
        &self,
        url: Url,
        body: Vec<u8>,
    ) -> impl Future<Output = Result<(StatusCode, Vec<u8>)>> + Send;
}

impl GnosisHttp for Client {
    async fn post(&self, url: Url, body: Vec<u8>) -> Result<(StatusCode, Vec<u8>)> {
        let response = self.post(url).body(body).send().await?;
        let status = response.status();
        Ok((status, response.bytes().await?.to_vec()))
    }
}

/// Client of Phanes Gnosis, which releases gnoses (API keys) over an end-to-end encrypted HTTP
/// round trip. Clones share the keys.
#[derive(Clone)]
pub struct GnosisClient<Http = Client> {
    url: Url,
    client_gnosis_private_key: Arc<SecretBox<StaticKey>>,
    phanes_gnosis_public_key: Arc<SecretBox<StaticKey>>,
    http: Http,
}

impl<Http: GnosisHttp> GnosisClient<Http> {
    /// The live or demo gnosis of `Key`, whose type picks the gnosis id.
    pub async fn fetch<Key: Gnosis>(&self, demo: bool) -> Result<Key> {
        let (initiator, first_message) = Initiator::write_request(
            &self.client_gnosis_private_key,
            &self.phanes_gnosis_public_key,
            &Request::new(Key::gnosis_id(demo), get_current_timestamp_nanoseconds()),
        )?;
        let (status, second_message) = self
            .http
            .post(self.url.join(GNOSIS_PATH)?, first_message)
            .await?;
        if !status.is_success() {
            bail!("Phanes answered {status}");
        }
        match initiator.read_response(&second_message)? {
            Response::Granted { gnosis } => Ok(gnosis),
            Response::Denied { reason } => bail!("Phanes denied it: {reason}"),
        }
    }
}

impl GnosisClient<Client> {
    /// Both keys were checked when the config was parsed.
    pub fn new(config: &GnosisClientConfig) -> Result<Self> {
        let client = Client::builder().timeout(REQUEST_TIMEOUT).build()?;
        Ok(Self {
            url: config.url.clone(),
            client_gnosis_private_key: Arc::new(SecretBox::new(Box::new(
                *config.client_gnosis_private_key.expose_secret(),
            ))),
            phanes_gnosis_public_key: Arc::new(SecretBox::new(Box::new(
                *config.phanes_gnosis_public_key.expose_secret(),
            ))),
            http: client,
        })
    }
}

/// Written by hand so `url` prints as one URL rather than `Url`'s fields; the keys print as
/// `[REDACTED]`.
impl Debug for GnosisClientConfig {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FormatResult {
        let Self {
            url,
            client_gnosis_private_key,
            phanes_gnosis_public_key,
        } = self;
        formatter
            .debug_struct("GnosisClientConfig")
            .field("url", &format_args!("{url}"))
            .field("client_gnosis_private_key", client_gnosis_private_key)
            .field("phanes_gnosis_public_key", phanes_gnosis_public_key)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::fmt::Debug;
    use std::sync::Mutex;

    use secrecy::ExposeSecret;
    use serde_json::{Value, from_str};
    use toml::de::Error as TomlError;

    use super::*;
    use crate::gnosis::binance::{BinanceApiKey, BinanceSbeApiKey};
    use crate::gnosis::{GnosisId, Responder};
    use crate::testing::test_keypair;
    use crate::time::NANOSECONDS_PER_SECOND;

    /// Any 32 bytes, base64-encoded, make a valid X25519 key for parsing.
    const DUMMY_KEY: &str = "AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA=";

    fn table_text(client_gnosis_private_key: &str) -> String {
        format!(
            "url = \"https://phanes.example\"\nclient_gnosis_private_key = \"{client_gnosis_private_key}\"\nphanes_gnosis_public_key = \"{DUMMY_KEY}\"\n"
        )
    }

    fn table(client_gnosis_private_key: &str) -> Result<GnosisClientConfig, TomlError> {
        toml::from_str(&table_text(client_gnosis_private_key))
    }

    #[test]
    fn table_prints_the_url_on_one_line_and_redacts_keys() {
        let config = table(DUMMY_KEY).expect("the table is valid");
        let expected = r#"GnosisClientConfig {
    url: https://phanes.example/,
    client_gnosis_private_key: SecretBox<[u8; 32]>([REDACTED]),
    phanes_gnosis_public_key: SecretBox<[u8; 32]>([REDACTED]),
}"#;
        assert_eq!(expected, format!("{config:#?}"));
    }

    #[test]
    fn invalid_key_or_unknown_field_is_refused() {
        assert!(table("not base64!").is_err());
        let valid_text = table_text(DUMMY_KEY);
        let unknown_field = format!("{valid_text}unknown = 1\n");
        assert!(toml::from_str::<GnosisClientConfig>(&unknown_field).is_err());
    }

    #[test]
    fn validate_refuses_unsupported_schemes_and_accepts_debug_plaintext() {
        let url = |text: &str| {
            toml::from_str::<GnosisClientConfig>(
                &table_text(DUMMY_KEY).replace("https://phanes.example", text),
            )
            .expect("the table is valid")
        };
        assert!(url("https://phanes.example").validate().is_ok());
        assert!(url("http://phanes.example").validate().is_ok());
        assert!(matches!(
            url("ftp://phanes.example").validate(),
            Err(GnosisUrlError::UnsupportedScheme(_))
        ));
    }

    const PHANES_URL: &str = "https://phanes.example";
    const GRANTED_SECRET: &str = "dummy-granted-secret";
    /// The live SBE gnosis, granted as `GRANTED_GNOSIS`.
    const GRANTED_GNOSIS_ID: GnosisId = GnosisId::BinanceSbeReal;
    /// The live trading gnosis, never granted.
    const DENIED_GNOSIS_ID: GnosisId = GnosisId::BinanceReal;
    const DENIAL_REASON: &str = "gnosis not allowed";
    /// `GRANTED_GNOSIS_ID` as Phanes sends it.
    fn granted_gnosis() -> String {
        format!(r#"{{"api_key": "{GRANTED_SECRET}"}}"#)
    }

    #[derive(Clone, Copy, PartialEq)]
    enum PhanesBehaviour {
        Normal,
        Offline,
        /// Answers every request with an empty 404, as for a client whose public key Phanes does not hold.
        ForgetClient,
        Garbage,
    }

    /// Phanes' end of the HTTP round trip, answered in process with the server half of the protocol.
    struct GnosisHttpMock {
        phanes_gnosis_private_key: SecretBox<StaticKey>,
        client_gnosis_public_key: SecretBox<StaticKey>,
        grants: HashMap<GnosisId, String>,
        behaviour: PhanesBehaviour,
        requests: Mutex<Vec<Request>>,
    }

    impl GnosisHttp for GnosisHttpMock {
        async fn post(&self, url: Url, body: Vec<u8>) -> Result<(StatusCode, Vec<u8>)> {
            if self.behaviour == PhanesBehaviour::Offline {
                bail!("Phanes is unreachable");
            }
            if url.path() != GNOSIS_PATH {
                return Ok((StatusCode::NOT_FOUND, Vec::new()));
            }
            let Ok(responder) = Responder::read_request(&self.phanes_gnosis_private_key, &body)
            else {
                return Ok((StatusCode::NOT_FOUND, Vec::new()));
            };
            let is_known_client = responder.client_public_key().expose_secret()
                == self.client_gnosis_public_key.expose_secret();
            if self.behaviour == PhanesBehaviour::ForgetClient || !is_known_client {
                return Ok((StatusCode::NOT_FOUND, Vec::new()));
            }
            let request = responder.parse_request()?;
            let response: Response<Value> = match self.grants.get(&request.gnosis_id) {
                Some(gnosis) => Response::Granted {
                    gnosis: from_str(gnosis)?,
                },
                None => Response::Denied {
                    reason: DENIAL_REASON.to_owned(),
                },
            };
            self.requests
                .lock()
                .expect("no test panics while holding the request log")
                .push(request);
            if self.behaviour == PhanesBehaviour::Garbage {
                return Ok((StatusCode::OK, b"garbage".to_vec()));
            }
            Ok((StatusCode::OK, responder.write_response(&response)?))
        }
    }

    /// A client wired to an in-process Phanes that grants `GRANTED_GNOSIS_ID`.
    struct GnosisClientFixture {
        client: GnosisClient<GnosisHttpMock>,
    }

    impl GnosisClientFixture {
        fn new() -> Self {
            let (phanes_gnosis_private_key, phanes_gnosis_public_key) = test_keypair();
            let (client_gnosis_private_key, client_gnosis_public_key) = test_keypair();
            let phanes = GnosisHttpMock {
                phanes_gnosis_private_key,
                client_gnosis_public_key,
                grants: HashMap::from([(GRANTED_GNOSIS_ID, granted_gnosis())]),
                behaviour: PhanesBehaviour::Normal,
                requests: Mutex::new(Vec::new()),
            };
            let client = GnosisClient {
                url: Url::parse(PHANES_URL).expect("PHANES_URL is a valid URL"),
                client_gnosis_private_key: Arc::new(client_gnosis_private_key),
                phanes_gnosis_public_key: Arc::new(phanes_gnosis_public_key),
                http: phanes,
            };
            Self { client }
        }

        fn phanes_behaves(&mut self, behaviour: PhanesBehaviour) {
            self.client.http.behaviour = behaviour;
        }

        fn expect_phanes_received(&self, gnosis_ids: &[GnosisId]) -> Vec<Request> {
            let requests = self
                .client
                .http
                .requests
                .lock()
                .expect("no test panics while holding the request log")
                .clone();
            let received: Vec<GnosisId> =
                requests.iter().map(|request| request.gnosis_id).collect();
            assert_eq!(gnosis_ids, received);
            requests
        }

        /// Fetches the live gnosis of `Key` and expects an error containing `expected`.
        async fn expect_error<Key: Gnosis + Debug>(&self, expected: &str) {
            let error = self
                .client
                .fetch::<Key>(false)
                .await
                .expect_err("the fetch is expected to fail");
            let message = format!("{error:#}");
            assert!(message.contains(expected), "{message}");
        }
    }

    #[tokio::test]
    async fn granted_gnosis_is_returned_and_request_carries_current_time() {
        let fixture = GnosisClientFixture::new();
        let before = get_current_timestamp_nanoseconds().get() / NANOSECONDS_PER_SECOND;
        let sbe_api_key: BinanceSbeApiKey = fixture
            .client
            .fetch(false)
            .await
            .expect("Phanes is expected to grant the gnosis");
        let after = get_current_timestamp_nanoseconds().get() / NANOSECONDS_PER_SECOND;
        assert_eq!(GRANTED_SECRET, sbe_api_key.api_key().expose_secret());
        let requests = fixture.expect_phanes_received(&[GRANTED_GNOSIS_ID]);
        let request_timestamp = requests[0].timestamp;
        assert!(
            before <= request_timestamp && request_timestamp <= after,
            "the request timestamp is between {before} and {after}, got {request_timestamp}"
        );
    }

    #[tokio::test]
    async fn denied_gnosis_is_an_error() {
        assert_eq!(DENIED_GNOSIS_ID, BinanceApiKey::gnosis_id(false));
        GnosisClientFixture::new()
            .expect_error::<BinanceApiKey>(DENIAL_REASON)
            .await;
    }

    #[tokio::test]
    async fn unknown_client_gets_not_found() {
        let mut fixture = GnosisClientFixture::new();
        fixture.phanes_behaves(PhanesBehaviour::ForgetClient);
        fixture.expect_error::<BinanceSbeApiKey>("404").await;
        fixture.expect_phanes_received(&[]);
    }

    #[tokio::test]
    async fn unreachable_phanes_is_an_error() {
        let mut fixture = GnosisClientFixture::new();
        fixture.phanes_behaves(PhanesBehaviour::Offline);
        fixture
            .expect_error::<BinanceSbeApiKey>("unreachable")
            .await;
    }

    #[tokio::test]
    async fn garbled_reply_is_rejected() {
        let mut fixture = GnosisClientFixture::new();
        fixture.phanes_behaves(PhanesBehaviour::Garbage);
        fixture.expect_error::<BinanceSbeApiKey>("noise").await;
    }

    #[test]
    fn client_accepts_parsed_keys() {
        assert!(
            GnosisClient::new(&table(DUMMY_KEY).expect("the table is valid")).is_ok(),
            "the production client accepts keys the config parsed"
        );
    }
}
