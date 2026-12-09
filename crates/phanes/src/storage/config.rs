//! The `[clickhouse]` table of `phanes.toml`. It lives with the store because Phanes is the only
//! writer today; a second service that needs ClickHouse can move it out then.

use secrecy::SecretString;
use serde::Deserialize;
use url::{Host, Url};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClickHouseConfig {
    /// Base URL, such as `http://127.0.0.1:8123`. Plain HTTP is only accepted to a loopback
    /// address; a remote endpoint must use HTTPS, because the password travels in a header.
    pub url: Url,
    pub database: String,
    pub user: String,
    pub password: SecretString,
}

#[derive(Debug, thiserror::Error)]
pub enum ClickHouseConfigError {
    #[error("{url} must use http or https")]
    UnsupportedScheme { url: String },
    #[error("{url} must not contain a user name or password")]
    CredentialsInUrl { url: String },
    #[error("{url} must be just a scheme, host and port")]
    NotAnOrigin { url: String },
    #[error("plain http is only allowed to loopback, but {url} is not loopback")]
    NonLoopbackHttp { url: String },
    #[error("{database} is not a valid ClickHouse database name")]
    InvalidDatabase { database: String },
    #[error("the ClickHouse user is empty")]
    EmptyUser,
}

impl ClickHouseConfig {
    pub fn validate(&self) -> Result<(), ClickHouseConfigError> {
        let url = self.url.origin().ascii_serialization();
        if !matches!(self.url.scheme(), "http" | "https") {
            return Err(ClickHouseConfigError::UnsupportedScheme { url });
        }
        if !self.url.username().is_empty() || self.url.password().is_some() {
            return Err(ClickHouseConfigError::CredentialsInUrl { url });
        }
        if self.url.path() != "/" || self.url.query().is_some() || self.url.fragment().is_some() {
            return Err(ClickHouseConfigError::NotAnOrigin { url });
        }
        if self.url.scheme() == "http" && !is_loopback(&self.url) {
            return Err(ClickHouseConfigError::NonLoopbackHttp { url });
        }
        if !is_identifier(&self.database) {
            return Err(ClickHouseConfigError::InvalidDatabase {
                database: self.database.clone(),
            });
        }
        if self.user.is_empty() {
            return Err(ClickHouseConfigError::EmptyUser);
        }
        Ok(())
    }
}

fn is_loopback(url: &Url) -> bool {
    match url.host() {
        Some(Host::Ipv4(address)) => address.is_loopback(),
        Some(Host::Ipv6(address)) => address.is_loopback(),
        Some(Host::Domain(domain)) => domain.eq_ignore_ascii_case("localhost"),
        None => false,
    }
}

fn is_identifier(text: &str) -> bool {
    let mut characters = text.chars();
    let Some(first) = characters.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == '_')
        && characters.all(|character| character.is_ascii_alphanumeric() || character == '_')
}

#[cfg(test)]
mod tests {
    use secrecy::{ExposeSecret, SecretString};

    use super::*;

    const VALID: &str = r#"
url = "http://127.0.0.1:8123"
database = "phanes"
user = "phanes"
password = "secret"
"#;

    fn config(text: &str) -> ClickHouseConfig {
        toml::from_str(text).expect("the config parses")
    }

    #[test]
    fn accepts_a_loopback_http_endpoint() {
        let config = config(VALID);
        config.validate().expect("the config is valid");
        assert_eq!(config.password.expose_secret(), "secret");
    }

    #[test]
    fn plain_http_must_stay_on_loopback() {
        let config = config(&VALID.replace("http://127.0.0.1:8123", "http://192.0.2.1:8123"));
        assert!(matches!(
            config.validate(),
            Err(ClickHouseConfigError::NonLoopbackHttp { .. })
        ));
    }

    #[test]
    fn rejects_credentials_without_quoting_them() {
        let config = config(&VALID.replace(
            "http://127.0.0.1:8123",
            "http://user:leaked_password@127.0.0.1:8123",
        ));
        let error = config.validate().expect_err("credentials are refused");
        assert!(matches!(
            error,
            ClickHouseConfigError::CredentialsInUrl { .. }
        ));
        assert!(!error.to_string().contains("leaked_password"));
    }

    #[test]
    fn rejects_an_invalid_database_or_empty_user() {
        let config = config(&VALID.replace("phanes", "phanes; DROP DATABASE phanes"));
        assert!(matches!(
            config.validate(),
            Err(ClickHouseConfigError::InvalidDatabase { .. })
        ));

        let config = ClickHouseConfig {
            url: Url::parse("http://127.0.0.1:8123").expect("url parses"),
            database: "phanes".to_owned(),
            user: String::new(),
            password: SecretString::from("secret"),
        };
        assert!(matches!(
            config.validate(),
            Err(ClickHouseConfigError::EmptyUser)
        ));
    }
}
