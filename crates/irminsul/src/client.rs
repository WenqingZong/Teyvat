//! The Irminsul (ClickHouse) client shared by the services.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use clickhouse::error::Error as ClickHouseError;
use clickhouse::{Client, Compression, RowOwned, RowWrite};
use secrecy::ExposeSecret;
use tokio::time::{MissedTickBehavior, interval};
use tracing::{info, warn};

use crate::config::IrminsulConfig;
use layline::http::REQUEST_TIMEOUT;

/// Irminsul plus a health flag that decides whether a service accepts new work.
#[derive(Debug)]
pub struct IrminsulClient {
    client: Client,
    healthy: AtomicBool,
}

impl IrminsulClient {
    /// Builds the HTTP client from a validated config.
    pub fn new(config: &IrminsulConfig) -> Self {
        let client = Client::default()
            .with_url(config.url.as_str())
            .with_database(config.database.clone())
            .with_user(config.user.clone())
            .with_password(config.password.expose_secret().to_owned())
            // Every row type names its columns, so the extra metadata round trip is not needed.
            .with_validation(false)
            .with_compression(Compression::None);
        Self {
            client,
            healthy: AtomicBool::new(false),
        }
    }

    /// One `INSERT`; empty rows send nothing.
    pub async fn insert<T: RowOwned + RowWrite>(
        &self,
        table: &str,
        rows: &[T],
    ) -> Result<(), ClickHouseError> {
        if rows.is_empty() {
            warn!("Trying to insert nothing to database");
            return Ok(());
        }
        let result = async {
            let mut insert = self
                .client
                .insert::<T>(table)
                .await?
                .with_timeouts(Some(REQUEST_TIMEOUT), Some(REQUEST_TIMEOUT));
            for row in rows {
                insert.write(row).await?;
            }
            insert.end().await?;
            Ok(())
        }
        .await;
        if let Err(error) = &result {
            warn!(error = %error, "Irminsul insert into {table} failed");
        }
        self.set_healthy(result.is_ok());
        result
    }

    pub fn is_healthy(&self) -> bool {
        self.healthy.load(Ordering::Relaxed)
    }

    /// One `SELECT 1`, logging every failure and every answer change.
    pub async fn check_health(&self) -> bool {
        match self.ping().await {
            Ok(()) => {
                self.set_healthy(true);
                true
            }
            Err(error) => {
                warn!(error = %error, "Irminsul health check failed");
                self.set_healthy(false);
                false
            }
        }
    }

    pub async fn run_health_probe(self: Arc<Self>, period: Duration) {
        let mut ticker = interval(period);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            ticker.tick().await;
            self.check_health().await;
        }
    }

    async fn ping(&self) -> Result<(), ClickHouseError> {
        self.client.query("SELECT 1").execute().await?;
        Ok(())
    }

    fn set_healthy(&self, healthy: bool) {
        let previous = self.healthy.swap(healthy, Ordering::Relaxed);
        if previous == healthy {
            return;
        }
        if healthy {
            info!("Irminsul is reachable");
        } else {
            warn!("Irminsul is unavailable");
        }
    }
}

#[cfg(test)]
mod tests {
    use clickhouse::Row;
    use clickhouse::test::{Mock, handlers};
    use secrecy::SecretString;
    use serde::{Deserialize, Serialize};
    use url::Url;

    use super::*;
    use layline::config::LogUrl;

    #[derive(Debug, PartialEq, Row, Serialize, Deserialize)]
    struct TestRow {
        id: u64,
        name: String,
    }

    fn config(mock: &Mock) -> IrminsulConfig {
        IrminsulConfig {
            url: LogUrl(Url::parse(mock.url()).expect("the mock URL parses")),
            database: "phanes".to_owned(),
            user: "phanes".to_owned(),
            password: SecretString::from("secret"),
        }
    }

    fn client(mock: &Mock) -> IrminsulClient {
        IrminsulClient::new(&config(mock))
    }

    #[tokio::test]
    async fn new_does_not_leak_the_password() {
        let mock = Mock::new();
        let debug = format!("{:?}", client(&mock));
        assert!(!debug.contains("secret"), "{debug}");
    }

    #[tokio::test]
    async fn inserts_every_row_in_one_request() {
        let mock = Mock::new();
        let client = client(&mock);
        let control = mock.add(handlers::record::<TestRow>());
        client
            .insert(
                "test",
                &[
                    TestRow {
                        id: 1,
                        name: "first".to_owned(),
                    },
                    TestRow {
                        id: 2,
                        name: "second".to_owned(),
                    },
                ],
            )
            .await
            .expect("the mock accepts the insert");
        let rows: Vec<TestRow> = control.collect().await;
        assert_eq!(
            rows,
            [
                TestRow {
                    id: 1,
                    name: "first".to_owned()
                },
                TestRow {
                    id: 2,
                    name: "second".to_owned()
                }
            ]
        );
        assert!(client.is_healthy());
    }

    #[tokio::test]
    async fn an_empty_insert_sends_no_request() {
        let mock = Mock::new();
        let client = client(&mock);
        client
            .insert::<TestRow>("test", &[])
            .await
            .expect("nothing to insert");
    }

    #[tokio::test]
    async fn a_failed_insert_marks_the_client_unhealthy() {
        let mock = Mock::new();
        let client = client(&mock);
        let _control = mock.add(handlers::failure(
            clickhouse::test::status::INTERNAL_SERVER_ERROR,
        ));
        assert!(
            client
                .insert(
                    "test",
                    &[TestRow {
                        id: 1,
                        name: "x".to_owned()
                    }]
                )
                .await
                .is_err()
        );
        assert!(!client.is_healthy());
    }

    #[tokio::test]
    async fn ping_reflects_the_server() {
        let mock = Mock::new();
        let healthy_client = client(&mock);
        let _control = mock.add(handlers::record_ddl());
        healthy_client.ping().await.expect("the mock answers");

        let mock = Mock::new();
        let unhealthy_client = client(&mock);
        let _control = mock.add(handlers::failure(
            clickhouse::test::status::SERVICE_UNAVAILABLE,
        ));
        assert!(unhealthy_client.ping().await.is_err());
    }

    #[tokio::test]
    async fn health_probe_marks_the_client_healthy() {
        let mut mock = Mock::new();
        mock.non_exhaustive();
        let client = Arc::new(client(&mock));
        let _control = mock.add(handlers::record_ddl());
        let probe = tokio::spawn(Arc::clone(&client).run_health_probe(Duration::from_secs(60)));
        tokio::time::timeout(Duration::from_secs(1), async {
            while !client.is_healthy() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the first probe runs immediately");
        probe.abort();
    }
}
