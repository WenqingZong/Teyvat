//! The ClickHouse store: two tables, written in order, acknowledged only after both.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use clickhouse::{Client, Compression, Row, RowOwned, RowWrite};
use secrecy::ExposeSecret;
use serde::{Deserialize, Serialize};
use tokio::time::{MissedTickBehavior, interval};
use tracing::{info, warn};

use super::ClickHouseConfig;
use crate::clients::Reporter;
use layline::celestia::Batch;
use layline::process_metrics::ProcessSample;

/// An insert that takes longer than this is a failed write; the caller must not acknowledge the
/// batch. The data volume is tiny, so this is generous.
const REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Process-level rows; one per sample in the batch.
const PROCESS_SAMPLES_TABLE: &str = "process_samples";
/// Thread-level rows; one per thread of each sample.
const THREAD_SAMPLES_TABLE: &str = "thread_samples";

/// The process fields of one sample. Column names are the ClickHouse names; `clickhouse::Row`
/// builds the `INSERT` column list from them.
#[derive(Debug, Serialize, Deserialize, Row)]
struct ProcessSampleRow {
    pub timestamp: u32,
    pub received_at: u32,
    pub client: String,
    pub process: String,
    pub sequence: u64,
    pub sample_index: u32,
    pub cpu_percent: f32,
    pub anonymous_memory_bytes: u64,
    pub file_memory_bytes: u64,
    pub shared_memory_bytes: u64,
    pub open_file_descriptors: u32,
    pub voluntary_context_switches_per_second: f32,
    pub involuntary_context_switches_per_second: f32,
    pub tcp_received_bytes_per_second: f32,
    pub tcp_sent_bytes_per_second: f32,
    pub thread_count: u32,
    pub sampling_duration_microseconds: u32,
}

/// One thread of one sample.
#[derive(Debug, Serialize, Deserialize, Row)]
struct ThreadSampleRow {
    pub timestamp: u32,
    pub received_at: u32,
    pub client: String,
    pub process: String,
    pub sequence: u64,
    pub sample_index: u32,
    pub thread_id: u32,
    pub thread_name: String,
    pub cpu_percent: f32,
    pub voluntary_context_switches_per_second: f32,
    pub involuntary_context_switches_per_second: f32,
}

/// ClickHouse plus a health flag that decides whether Celestia accepts new connections.
#[derive(Debug)]
pub struct ClickHouseStore {
    client: Client,
    healthy: AtomicBool,
}

impl ClickHouseStore {
    /// Builds the HTTP client from a validated config.
    pub fn new(config: &ClickHouseConfig) -> Self {
        let client = Client::default()
            .with_url(config.url.as_str())
            .with_database(config.database.clone())
            .with_user(config.user.clone())
            .with_password(config.password.expose_secret().to_owned())
            // Every row type names its columns, so the extra metadata round trip is not needed.
            .with_validation(false)
            // The caller acknowledges a batch only after this returns, so it must reach disk.
            .with_setting("fsync_after_insert", "1")
            .with_compression(Compression::None);
        Self::with_client(client)
    }

    fn with_client(client: Client) -> Self {
        Self {
            client,
            healthy: AtomicBool::new(false),
        }
    }

    #[cfg(test)]
    pub(crate) fn from_client(client: Client) -> Self {
        Self::with_client(client)
    }

    // AI TODO: 拒绝这类inline的长path, 直接在import时就改成ClickhouseError
    async fn ping(&self) -> Result<(), clickhouse::error::Error> {
        self.client.query("SELECT 1").execute().await?;
        Ok(())
    }

    async fn insert<T: RowOwned + RowWrite>(
        &self,
        table: &str,
        rows: &[T],
    ) -> Result<(), clickhouse::error::Error> {
        if rows.is_empty() {
            return Ok(());
        }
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

    pub fn is_healthy(&self) -> bool {
        self.healthy.load(Ordering::Relaxed)
    }

    /// One `SELECT 1`, logging only when the answer changes. The probe runs once at startup and
    /// then every `period`.
    pub async fn check_health(&self) -> bool {
        let healthy = self.ping().await.is_ok();
        self.set_healthy(healthy);
        healthy
    }

    pub async fn run_health_probe(self: Arc<Self>, period: Duration) {
        let mut ticker = interval(period);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            ticker.tick().await;
            self.check_health().await;
        }
    }

    fn set_healthy(&self, healthy: bool) {
        let previous = self.healthy.swap(healthy, Ordering::Relaxed);
        if previous == healthy {
            return;
        }
        if healthy {
            info!("ClickHouse is reachable");
        } else {
            warn!("ClickHouse is unavailable");
        }
    }

    /// Writes the process rows first and the thread rows second. A failure leaves the batch
    /// unacknowledged; the client resends it, and `ReplacingMergeTree` collapses the process rows
    /// written before the failure.
    pub async fn insert_batch(
        &self,
        reporter: &Reporter,
        batch: &Batch,
        received_at: u32,
        // AI TODO: 同样的, 不要在这里添加长路径, 直接在import里携程ClickhouseError
    ) -> Result<(), clickhouse::error::Error> {
        let (process_rows, thread_rows) = rows_for_batch(reporter, batch, received_at);
        let result = async {
            self.insert(PROCESS_SAMPLES_TABLE, &process_rows).await?;
            self.insert(THREAD_SAMPLES_TABLE, &thread_rows).await?;
            Ok::<(), clickhouse::error::Error>(())
        }
        .await;
        match result {
            Ok(()) => {
                self.set_healthy(true);
                Ok(())
            }
            Err(error) => {
                self.set_healthy(false);
                Err(error)
            }
        }
    }
}

/// A batch belongs to one reporter, so every row carries the same client and process. Samples keep
/// their order as `sample_index`; threads keep the sample's index and their own id.
fn rows_for_batch(
    reporter: &Reporter,
    batch: &Batch,
    received_at: u32,
) -> (Vec<ProcessSampleRow>, Vec<ThreadSampleRow>) {
    let mut process_rows = Vec::with_capacity(batch.samples.len());
    let mut thread_rows = Vec::new();
    for (index, sample) in batch.samples.iter().enumerate() {
        let sample_index = u32::try_from(index).expect("a batch has fewer than u32::MAX samples");
        let row = process_row(reporter, sample, batch.sequence, sample_index, received_at);
        process_rows.push(row);
        for thread in &sample.threads {
            thread_rows.push(ThreadSampleRow {
                timestamp: sample.timestamp_seconds.get(),
                received_at,
                client: reporter.client.as_str().to_owned(),
                process: reporter.process_name.clone(),
                sequence: batch.sequence,
                sample_index,
                thread_id: thread.thread_id,
                thread_name: thread.name.clone(),
                cpu_percent: thread.cpu_percent,
                voluntary_context_switches_per_second: thread.voluntary_context_switches_per_second,
                involuntary_context_switches_per_second: thread
                    .involuntary_context_switches_per_second,
            });
        }
    }
    (process_rows, thread_rows)
}

fn process_row(
    reporter: &Reporter,
    sample: &ProcessSample,
    sequence: u64,
    sample_index: u32,
    received_at: u32,
) -> ProcessSampleRow {
    let kibibytes_to_bytes = |kibibytes: u32| u64::from(kibibytes) * 1024;
    ProcessSampleRow {
        timestamp: sample.timestamp_seconds.get(),
        received_at,
        client: reporter.client.as_str().to_owned(),
        process: reporter.process_name.clone(),
        sequence,
        sample_index,
        cpu_percent: sample.cpu_percent,
        anonymous_memory_bytes: kibibytes_to_bytes(sample.memory.anonymous_kibibytes),
        file_memory_bytes: kibibytes_to_bytes(sample.memory.file_kibibytes),
        shared_memory_bytes: kibibytes_to_bytes(sample.memory.shared_memory_kibibytes),
        open_file_descriptors: sample.open_file_descriptors,
        voluntary_context_switches_per_second: sample.voluntary_context_switches_per_second,
        involuntary_context_switches_per_second: sample.involuntary_context_switches_per_second,
        tcp_received_bytes_per_second: sample.tcp_received_bytes_per_second,
        tcp_sent_bytes_per_second: sample.tcp_sent_bytes_per_second,
        thread_count: u32::try_from(sample.threads.len())
            .expect("a process has fewer than u32::MAX threads"),
        sampling_duration_microseconds: sample.sampling_duration_microseconds,
    }
}

#[cfg(test)]
impl ClickHouseStore {
    /// Connection tests that never write a batch still need an accepted upgrade.
    pub(crate) fn mark_healthy(&self) {
        self.set_healthy(true);
    }
}

#[cfg(test)]
mod tests {
    use clickhouse::Client;
    use clickhouse::Compression;
    use clickhouse::test::{Mock, handlers};

    use super::*;
    use crate::clients::ClientName;
    use layline::testing::test_process_sample;

    const RECEIVED_AT: u32 = 1_764_000_000;
    const SEQUENCE: u64 = 7;

    fn reporter() -> Reporter {
        Reporter {
            client: ClientName::from("Osaka"),
            process_name: "market_data_provider".to_owned(),
        }
    }

    fn store(mock: &Mock) -> ClickHouseStore {
        ClickHouseStore::from_client(
            Client::default()
                .with_url(mock.url())
                .with_validation(false)
                .with_compression(Compression::None),
        )
    }

    fn batch(sample: ProcessSample) -> Batch {
        Batch {
            sequence: SEQUENCE,
            samples: vec![sample],
        }
    }

    #[tokio::test]
    async fn writes_process_rows_then_thread_rows() {
        let mock = Mock::new();
        let store = store(&mock);
        let sample = test_process_sample();
        let process_control = mock.add(handlers::record::<ProcessSampleRow>());
        let thread_control = mock.add(handlers::record::<ThreadSampleRow>());
        store
            .insert_batch(&reporter(), &batch(sample.clone()), RECEIVED_AT)
            .await
            .expect("the mock stores both tables");

        let process_rows: Vec<ProcessSampleRow> = process_control.collect().await;
        assert_eq!(process_rows.len(), 1);
        let row = &process_rows[0];
        assert_eq!(row.timestamp, sample.timestamp_seconds.get());
        assert_eq!(row.received_at, RECEIVED_AT);
        assert_eq!(row.client, "Osaka");
        assert_eq!(row.process, "market_data_provider");
        assert_eq!(row.sequence, SEQUENCE);
        assert_eq!(row.sample_index, 0);
        assert_eq!(row.cpu_percent, sample.cpu_percent);
        assert_eq!(
            row.anonymous_memory_bytes,
            u64::from(sample.memory.anonymous_kibibytes) * 1024
        );
        assert_eq!(row.thread_count, sample.threads.len() as u32);

        let thread_rows: Vec<ThreadSampleRow> = thread_control.collect().await;
        assert_eq!(thread_rows.len(), sample.threads.len());
        for (row, thread) in thread_rows.iter().zip(&sample.threads) {
            assert_eq!(row.thread_id, thread.thread_id);
            assert_eq!(row.thread_name, thread.name);
            assert_eq!(row.sample_index, 0);
            assert_eq!(row.cpu_percent, thread.cpu_percent);
        }
        assert!(store.is_healthy());
    }

    #[tokio::test]
    async fn multiple_samples_get_increasing_indices() {
        let mock = Mock::new();
        let store = store(&mock);
        let sample = test_process_sample();
        let process_control = mock.add(handlers::record::<ProcessSampleRow>());
        let thread_control = mock.add(handlers::record::<ThreadSampleRow>());
        let batch = Batch {
            sequence: SEQUENCE,
            samples: vec![sample.clone(), sample],
        };
        store
            .insert_batch(&reporter(), &batch, RECEIVED_AT)
            .await
            .expect("the mock stores both tables");

        let process_rows: Vec<ProcessSampleRow> = process_control.collect().await;
        assert_eq!(
            process_rows
                .iter()
                .map(|row| row.sample_index)
                .collect::<Vec<_>>(),
            [0, 1]
        );
        let thread_rows: Vec<ThreadSampleRow> = thread_control.collect().await;
        assert!(
            thread_rows.iter().any(|row| row.sample_index == 1),
            "thread rows carry the sample index"
        );
    }

    #[tokio::test]
    async fn a_failed_process_insert_stops_before_threads_and_marks_unhealthy() {
        let mock = Mock::new();
        let store = store(&mock);
        let _control = mock.add(handlers::failure(
            clickhouse::test::status::INTERNAL_SERVER_ERROR,
        ));
        let result = store
            .insert_batch(&reporter(), &batch(test_process_sample()), RECEIVED_AT)
            .await;
        assert!(result.is_err());
        assert!(!store.is_healthy());
    }

    #[tokio::test]
    async fn health_probe_marks_the_store_healthy() {
        let mut mock = Mock::new();
        mock.non_exhaustive();
        let store = std::sync::Arc::new(store(&mock));
        let _control = mock.add(handlers::record_ddl());
        let probe =
            tokio::spawn(std::sync::Arc::clone(&store).run_health_probe(Duration::from_secs(60)));
        tokio::time::timeout(Duration::from_secs(1), async {
            while !store.is_healthy() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the first probe runs immediately");
        probe.abort();
    }

    #[tokio::test]
    async fn health_check_reflects_the_server() {
        let mock = Mock::new();
        let healthy_store = store(&mock);
        let _control = mock.add(handlers::record_ddl());
        assert!(healthy_store.check_health().await);

        let mock = Mock::new();
        let unhealthy_store = store(&mock);
        let _control = mock.add(handlers::failure(
            clickhouse::test::status::SERVICE_UNAVAILABLE,
        ));
        assert!(!unhealthy_store.check_health().await);
    }
}
