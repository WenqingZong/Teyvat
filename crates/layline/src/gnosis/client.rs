//! The client side's config of Gnosis: the `[gnosis_client]` table of every service that fetches
//! gnoses from Phanes, beside `celestia::client::CelestiaClientConfig`, the table of every
//! service that reports to Celestia.

use std::fmt::{Debug, Formatter, Result as FormatResult};

use secrecy::SecretBox;
use serde::Deserialize;
use url::Url;

use crate::build::RELEASE_BUILD;
use crate::config::transport_is_acceptable;
use crate::noise::{StaticKey, deserialize_key};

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
    use toml::de::Error as TomlError;

    use super::*;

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
}
