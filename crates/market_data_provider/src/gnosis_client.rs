//! The provider's alerting wrapper around the shared Phanes Gnosis client, plus the startup error
//! path. The HTTP client itself is in `layline::gnosis::client`.

use anyhow::Result;
use tracing::info;

use crate::alert::{SendAlert, alert_and_panic};
use crate::exit_reason::ExitReason;
use layline::gnosis::Gnosis;
pub(crate) use layline::gnosis::client::GnosisClient;

/// Where gnoses come from; the connector asks only when a topic needs one.
pub(crate) trait GnosisSource {
    /// The live or demo gnosis of `Key`, whose type picks the gnosis id.
    async fn fetch_gnosis<Key: Gnosis>(&self, demo: bool) -> Result<Key>;
}

impl GnosisSource for GnosisClient {
    async fn fetch_gnosis<Key: Gnosis>(&self, demo: bool) -> Result<Key> {
        self.fetch(demo).await
    }
}

/// Fetches the live or demo gnosis of `Key`. Failing to get it is an unrecoverable startup error:
/// alerts the phone, then panics with `ExitReason::GnosisUnavailable`, which the binary's panic
/// hook turns into the exit code.
pub(crate) async fn fetch_gnosis_or_panic<Key: Gnosis>(
    source: &impl GnosisSource,
    alert: &impl SendAlert,
    demo: bool,
) -> Key {
    let gnosis_id = Key::gnosis_id(demo);
    match source.fetch_gnosis::<Key>(demo).await {
        Ok(gnosis) => {
            info!("fetched gnosis {gnosis_id} from Phanes");
            gnosis
        }
        Err(error) => match alert_and_panic(
            alert,
            &format!("Market Data Provider Cannot Query Gnosis {gnosis_id}"),
            &format!("cannot get gnosis {gnosis_id} from Phanes: {error:#}"),
            ExitReason::GnosisUnavailable,
        )
        .await {},
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::cell::RefCell;
    use std::collections::HashMap;
    use std::fmt::Debug;

    use anyhow::bail;
    use secrecy::ExposeSecret;
    use serde_json::from_str;
    use url::Url;

    use super::*;
    use crate::alert::tests::{RecordingAlert, expect_alert_and_panic};
    use layline::config::LogUrl;
    use layline::gnosis::GnosisId;
    use layline::gnosis::binance::{BinanceApiKey, BinanceSbeApiKey};
    use layline::gnosis::client::GnosisClientConfig;
    use layline::testing::test_keypair;

    const GRANTED_SECRET: &str = "dummy-granted-secret";
    /// The live SBE gnosis, granted as `GRANTED_GNOSIS`.
    const GRANTED_GNOSIS_ID: GnosisId = GnosisId::BinanceSbeReal;
    /// The demo SBE gnosis, granted with fields that are not those of `BinanceSbeApiKey`.
    const MISNAMED_GNOSIS_ID: GnosisId = GnosisId::BinanceSbeDemo;
    const MISNAMED_GNOSIS: &str = r#"{"secret_key": "dummy-misnamed-secret"}"#;
    const DENIAL_REASON: &str = "gnosis not allowed";

    /// `GRANTED_GNOSIS_ID` as Phanes sends it.
    fn granted_gnosis() -> String {
        format!(r#"{{"api_key": "{GRANTED_SECRET}"}}"#)
    }

    /// For code that needs a production `GnosisClient` but never fetches a gnosis.
    pub(crate) fn unreachable_gnosis_client() -> GnosisClient {
        let (client_gnosis_private_key, _) = test_keypair();
        let (_, phanes_gnosis_public_key) = test_keypair();
        let config = GnosisClientConfig {
            url: LogUrl(Url::parse("https://phanes.invalid").expect("the test URL is valid")),
            client_gnosis_private_key,
            phanes_gnosis_public_key,
        };
        GnosisClient::new(&config).expect("the test config is valid")
    }

    /// Grants the gnoses in `grants`, each a JSON object as Phanes sends it, denies the rest, and
    /// records every gnosis id asked for.
    #[derive(Default)]
    pub(crate) struct MockGnosisSource {
        pub(crate) grants: HashMap<GnosisId, String>,
        pub(crate) offline: bool,
        pub(crate) requested_gnosis_ids: RefCell<Vec<GnosisId>>,
    }

    impl GnosisSource for MockGnosisSource {
        async fn fetch_gnosis<Key: Gnosis>(&self, demo: bool) -> Result<Key> {
            let gnosis_id = Key::gnosis_id(demo);
            self.requested_gnosis_ids.borrow_mut().push(gnosis_id);
            if self.offline {
                bail!("Phanes is unreachable");
            }
            match self.grants.get(&gnosis_id) {
                Some(gnosis) => Ok(from_str(gnosis)?),
                None => bail!("Phanes denied it: {DENIAL_REASON}"),
            }
        }
    }

    fn gnosis_source_granting_test_gnoses() -> MockGnosisSource {
        MockGnosisSource {
            grants: HashMap::from([
                (GRANTED_GNOSIS_ID, granted_gnosis()),
                (MISNAMED_GNOSIS_ID, MISNAMED_GNOSIS.to_owned()),
            ]),
            ..MockGnosisSource::default()
        }
    }

    /// Fetches the live or demo gnosis of `Key`, expects it to panic, and returns the one alert.
    async fn expect_fetch_or_panic_to_alert<Key: Gnosis + Debug>(demo: bool) -> String {
        let gnosis_source = gnosis_source_granting_test_gnoses();
        let alert = RecordingAlert::default();
        let recorded = expect_alert_and_panic(
            fetch_gnosis_or_panic::<Key>(&gnosis_source, &alert, demo),
            &alert,
            ExitReason::GnosisUnavailable,
        )
        .await;
        let gnosis_id = Key::gnosis_id(demo);
        assert!(
            recorded.starts_with(&format!(
                "Market Data Provider Cannot Query Gnosis {gnosis_id}"
            )),
            "{recorded}"
        );
        recorded
    }

    #[tokio::test]
    async fn fetch_or_panic_returns_the_gnosis_without_alerting() {
        let alert = RecordingAlert::default();
        let sbe_api_key: BinanceSbeApiKey =
            fetch_gnosis_or_panic(&gnosis_source_granting_test_gnoses(), &alert, false).await;
        assert_eq!(GRANTED_SECRET, sbe_api_key.api_key().expose_secret());
        assert!(alert.alerts().is_empty());
    }

    #[tokio::test]
    async fn fetch_or_panic_alerts_the_gnosis_id_then_panics_with_its_exit_reason() {
        let alert = expect_fetch_or_panic_to_alert::<BinanceApiKey>(false).await;
        assert!(alert.contains(DENIAL_REASON), "{alert}");
    }

    #[tokio::test]
    async fn gnosis_with_other_fields_alerts_its_field_names_but_never_its_values() {
        assert_eq!(MISNAMED_GNOSIS_ID, BinanceSbeApiKey::gnosis_id(true));
        let alert = expect_fetch_or_panic_to_alert::<BinanceSbeApiKey>(true).await;
        assert!(alert.contains("secret_key"), "{alert}");
        assert!(!alert.contains("dummy-misnamed-secret"), "{alert}");
    }
}
