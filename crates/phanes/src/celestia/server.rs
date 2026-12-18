//! Phanes side: accepts a client's Celestia WebSocket, identifies the client by the public key of
//! its handshake and the process by the handshake's `Hello`, logs every sample and acks each batch.

use std::collections::HashMap;
use std::num::NonZeroU64;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use axum::Router;
use axum::extract::State;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response as HttpResponse};
use axum::routing::get;
use clickhouse::Row;
use clickhouse::error::Error as ClickHouseError;
use futures::SinkExt;
use secrecy::SecretBox;
use serde::{Deserialize, Serialize};
use tokio::select;
use tokio::spawn;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::oneshot::error::TryRecvError;
use tokio::sync::oneshot::{Receiver as OneshotReceiver, Sender as OneshotSender, channel};
use tokio::time::{sleep, timeout};
use tracing::{info, warn};

use super::ConnectionError;
use crate::client_filter::IpClientName;
use crate::clients::{ClientName, Clients, Reporter, identify};
use crate::notify::{Notification, ThrottledNotificationSender, enqueue};
use crate::request_details::{LOG_INDENT, RequestDetails, RequestHead};
use crate::service::Service;
use irminsul::IrminsulClient;
use layline::celestia::{
    Accepted, Ack, Batch, CELESTIA_PATH, CelestiaError, Hello, Responder, Sample, Session,
};
use layline::noise::{MAX_NOISE_MESSAGE_LENGTH, StaticKey};
use layline::process_metrics::{ProcessMetrics, THREAD_METRICS_LEGEND};
use layline::time::{NANOSECONDS_PER_SECOND, get_current_timestamp_nanoseconds};

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// The client pings every 30 seconds besides sending its samples, so silence means it is gone.
const IDLE_TIMEOUT: Duration = Duration::from_secs(90);
/// A reconnect after a shorter silence is a link blip, such as a Cloudflare Tunnel reconnect, and
/// is only logged. A silence of `IDLE_TIMEOUT` has already been pushed as a loss, so this stays
/// below it.
const RECONNECT_PUSH_MIN_SILENCE: Duration = Duration::from_secs(60);
const _: () = assert!(RECONNECT_PUSH_MIN_SILENCE.as_secs() < IDLE_TIMEOUT.as_secs());
/// How long a lost connection waits for its reporter to reconnect before the phone is told.
#[cfg(not(test))]
const DISCONNECT_NOTIFY_DELAY: Duration = Duration::from_secs(15);
/// Short enough for the connection tests, which only wait for the push.
#[cfg(test)]
const DISCONNECT_NOTIFY_DELAY: Duration = Duration::from_millis(100);
/// The reason the close push gives when the client closed the connection without naming one.
const CLOSED_BY_CLIENT_REASON: &str = "原因未汇报";

pub struct CelestiaState {
    celestia_private_key: SecretBox<StaticKey>,
    /// `None` in debug builds: samples are logged, never stored. `src/bin/phanes.rs` makes that
    /// choice from the build profile; request handling only checks whether a database is attached.
    irminsul_client: Option<Arc<IrminsulClient>>,
    clients: Arc<Clients>,
    notification_sender: UnboundedSender<Notification>,
    unauthenticated_notification_sender: ThrottledNotificationSender,
    /// The open connection of each reporter. A reporter that connects again while Phanes still
    /// holds its old connection, one whose link died unnoticed, replaces it: dropping the old
    /// connection's sender ends it.
    connections: Mutex<HashMap<Reporter, OneshotSender<()>>>,
    /// Lost connections waiting out `DISCONNECT_NOTIFY_DELAY`. A reconnection drops the sender and
    /// cancels the push.
    pending_disconnections: Mutex<HashMap<Reporter, OneshotSender<()>>>,
}
impl CelestiaState {
    pub fn new(
        celestia_private_key: SecretBox<StaticKey>,
        clients: Arc<Clients>,
        notification_sender: UnboundedSender<Notification>,
        irminsul_client: Option<Arc<IrminsulClient>>,
    ) -> Self {
        Self {
            celestia_private_key,
            clients,
            irminsul_client,
            unauthenticated_notification_sender: ThrottledNotificationSender::new(
                notification_sender.clone(),
            ),
            notification_sender,
            connections: Mutex::default(),
            pending_disconnections: Mutex::default(),
        }
    }

    /// Registers the connection whose receiver `new_sender` pairs with. Returns the sender of the
    /// reporter's previous connection, which this one replaces; dropping it tells that connection.
    fn register(
        &self,
        reporter: &Reporter,
        new_sender: OneshotSender<()>,
    ) -> Option<OneshotSender<()>> {
        self.lock_connections().insert(reporter.clone(), new_sender)
    }

    /// Forgets the connection whose sender `new_receiver` pairs with and returns that sender;
    /// `None` if a newer connection of the reporter has already replaced it.
    fn unregister(
        &self,
        reporter: &Reporter,
        new_receiver: &mut OneshotReceiver<()>,
    ) -> Option<OneshotSender<()>> {
        let mut connections = self.lock_connections();
        // Only a replacement drops this connection's sender while it is registered.
        if matches!(new_receiver.try_recv(), Err(TryRecvError::Closed)) {
            return None;
        }
        connections.remove(reporter)
    }

    fn lock_connections(&self) -> MutexGuard<'_, HashMap<Reporter, OneshotSender<()>>> {
        self.connections
            .lock()
            .expect("nothing panics while holding the connections")
    }

    /// Returns whether a lost connection of `reporter` was still waiting to be pushed and cancels
    /// that push.
    fn cancel_pending_disconnection(&self, reporter: &Reporter) -> bool {
        self.lock_pending_disconnections()
            .remove(reporter)
            .is_some()
    }

    /// Removes the pending disconnect whose sender `receiver` pairs with; `false` if a
    /// reconnection already canceled it.
    fn take_pending_disconnection(
        &self,
        reporter: &Reporter,
        receiver: &mut OneshotReceiver<()>,
    ) -> bool {
        let mut pending = self.lock_pending_disconnections();
        if matches!(receiver.try_recv(), Err(TryRecvError::Closed)) {
            return false;
        }
        pending.remove(reporter).is_some()
    }

    fn lock_pending_disconnections(&self) -> MutexGuard<'_, HashMap<Reporter, OneshotSender<()>>> {
        self.pending_disconnections
            .lock()
            .expect("nothing panics while holding pending disconnections")
    }
}

pub fn router(state: Arc<CelestiaState>) -> Router {
    Router::new()
        .route(CELESTIA_PATH, get(upgrade))
        .with_state(state)
}

async fn upgrade(
    State(state): State<Arc<CelestiaState>>,
    ip_client_name: IpClientName,
    request_head: RequestHead,
    websocket: WebSocketUpgrade,
) -> HttpResponse {
    if state
        .irminsul_client
        .as_ref()
        .is_some_and(|client| !client.is_healthy())
    {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    websocket
        .max_message_size(MAX_NOISE_MESSAGE_LENGTH)
        .on_upgrade(move |mut socket| async move {
            let (mut session, reporter) =
                match handshake(&mut socket, &state, ip_client_name.0.as_ref()).await {
                    Ok(established) => established,
                    Err(error) => {
                        return report_connection_error(
                            &state,
                            None,
                            ip_client_name,
                            request_head,
                            &error,
                        );
                    }
                };
            let reconnected_within_delay = state.cancel_pending_disconnection(&reporter);
            let (new_sender, mut new_receiver) = channel();
            if let Some(previous_sender) = state.register(&reporter, new_sender) {
                // Dropping it tells the previous connection that it was replaced; that connection
                // pushes the reconnect once it has ended, so the phone never reads a loss after
                // the reconnect.
                drop(previous_sender);
                info!("Celestia reporter {reporter} reconnected, replacing its old connection");
            } else if reconnected_within_delay {
                info!("Celestia reporter {reporter} reconnected before its loss was pushed");
            } else {
                info!("Celestia reporter {reporter} connected");
                enqueue(
                    &state.notification_sender,
                    Notification::CelestiaConnected {
                        reporter: reporter.clone(),
                    },
                );
            }
            let mut last_message_at = Instant::now();
            let exchange = exchange_batches(
                socket,
                &mut session,
                state.irminsul_client.as_deref(),
                &reporter,
                &mut last_message_at,
            );
            let exchange_result = select! {
                exchange_result = exchange => exchange_result,
                _ = &mut new_receiver => Err(ConnectionError::Replaced),
            };
            match &exchange_result {
                Ok(reason) => info!("Celestia reporter {reporter} disconnected: {reason}"),
                Err(error) => report_connection_error(
                    &state,
                    Some(&reporter),
                    ip_client_name,
                    request_head,
                    error,
                ),
            }
            // Checked after the exchange ends whatever ended it: a connection that ended on its
            // own just as its replacement arrived still announces the reconnect.
            let own_sender_option = state.unregister(&reporter, &mut new_receiver);
            match own_sender_option {
                // A newer connection of the reporter replaced this one.
                None => {
                    if let Some(notification) =
                        reconnect_notification(reporter, last_message_at.elapsed())
                    {
                        enqueue(&state.notification_sender, notification);
                    }
                }
                Some(_own_sender) => match exchange_result {
                    Ok(reason) => enqueue(
                        &state.notification_sender,
                        Notification::CelestiaClosed { reporter, reason },
                    ),
                    // A database failure is Phanes' problem, not a lost link: the client keeps the
                    // batches and resends them, so do not tell the phone the reporter vanished.
                    Err(ConnectionError::Storage(_)) => {}
                    Err(error) => schedule_disconnection_notification(
                        Arc::clone(&state),
                        reporter,
                        error.to_string(),
                    ),
                },
            }
        })
}

/// Pushes the loss of `reporter` after `DISCONNECT_NOTIFY_DELAY`, unless a reconnection cancels it
/// first.
fn schedule_disconnection_notification(
    state: Arc<CelestiaState>,
    reporter: Reporter,
    reason: String,
) {
    let (cancel_sender, mut cancel_receiver) = channel();
    state
        .lock_pending_disconnections()
        .insert(reporter.clone(), cancel_sender);
    spawn(async move {
        select! {
            _ = &mut cancel_receiver => return,
            _ = sleep(DISCONNECT_NOTIFY_DELAY) => {}
        }
        if state.take_pending_disconnection(&reporter, &mut cancel_receiver) {
            enqueue(
                &state.notification_sender,
                Notification::CelestiaDisconnected { reporter, reason },
            );
        }
    });
}

/// The push for a connection that a newer connection of its reporter replaced: `None`, only a log
/// line, when the old connection was silent for less than `RECONNECT_PUSH_MIN_SILENCE`.
fn reconnect_notification(reporter: Reporter, silence: Duration) -> Option<Notification> {
    if silence < RECONNECT_PUSH_MIN_SILENCE {
        info!("Celestia reporter {reporter} reconnected after {silence:?} of silence, not pushed");
        return None;
    }
    Some(Notification::CelestiaReconnected { reporter, silence })
}

/// Security events are logged with the whole request and pushed; the rest only logged.
/// `reporter_option` is `None` until the handshake has finished.
fn report_connection_error(
    state: &CelestiaState,
    reporter_option: Option<&Reporter>,
    ip_client_name: IpClientName,
    request_head: RequestHead,
    error: &ConnectionError,
) {
    let caller = reporter_option.map_or_else(
        || "an unidentified reporter".to_owned(),
        |reporter| format!("reporter {reporter}"),
    );
    match error {
        ConnectionError::Rejected { reason, frame } => {
            let request = RequestDetails::new(request_head, frame);
            warn!(
                "Celestia security event from {caller}\n{LOG_INDENT}reason: {reason}\n\
                 {LOG_INDENT}client by IP: {ip_client_name}\n{request}"
            );
            state
                .unauthenticated_notification_sender
                .enqueue(|suppressed| Notification::Unauthenticated {
                    service: Service::Celestia,
                    reason: reason.clone(),
                    ip_client_name_option: ip_client_name.0,
                    request,
                    suppressed,
                });
        }
        _ => warn!("Celestia connection of {caller} ended: {error}"),
    }
}

/// Runs until the client closes the connection, returning the reason it gave, such as the signal
/// that stopped it. Runtime errors only end this connection; the client reconnects and resends
/// unacked batches. `last_message_at` is when the client last sent anything.
async fn exchange_batches(
    mut socket: WebSocket,
    session: &mut Session,
    irminsul_client: Option<&IrminsulClient>,
    reporter: &Reporter,
    last_message_at: &mut Instant,
) -> Result<String, ConnectionError> {
    loop {
        let message = match receive(&mut socket, IDLE_TIMEOUT).await {
            Ok(message) => message,
            // The stream ended without a close frame: the client still went away, so this is the
            // same intentional close as an empty Close frame.
            Err(ConnectionError::Closed) => return Ok(CLOSED_BY_CLIENT_REASON.to_owned()),
            Err(error) => return Err(error),
        };
        *last_message_at = Instant::now();
        match message {
            Message::Binary(ciphertext) => {
                let batch: Batch = session.decrypt(&ciphertext).map_err(|error| match error {
                    CelestiaError::Noise(error) => ConnectionError::Rejected {
                        reason: format!("frame failed decryption: {error}"),
                        frame: ciphertext,
                    },
                    CelestiaError::Payload(error) => ConnectionError::Payload(error),
                })?;
                if let Some(irminsul_client) = irminsul_client {
                    insert_batch(irminsul_client, reporter, &batch).await?;
                }
                let Batch { sequence, samples } = batch;
                // The timestamp tells a resent sample from a fresh one.
                for sample in &samples {
                    match sample {
                        Sample::Process(sample) => {
                            let timestamp_seconds = sample.timestamp_seconds;
                            info!(
                                "{reporter} #{sequence} taken at {timestamp_seconds}: process metrics: {sample}"
                            );
                            let threads = sample.format_threads();
                            info!(
                                "{reporter} #{sequence}: thread metrics ({THREAD_METRICS_LEGEND}): {threads}"
                            );
                        }
                        // One window's report per ring, in the same words the strategy printed
                        // locally, so the two views can be compared line by line.
                        Sample::Latency(report) => {
                            for line in report.format_lines() {
                                info!("{reporter} #{sequence} latency: {line}");
                            }
                        }
                    }
                }
                let ack = session
                    .encrypt(&Ack { sequence })
                    .expect("an ack always encrypts");
                socket.send(Message::Binary(ack.into())).await?;
            }
            // tungstenite queues the pong / close reply itself but only sends it on the next
            // read, write or flush; flush now, a dropped socket would never send the close.
            Message::Ping(_) => socket.flush().await?,
            Message::Pong(_) => {}
            Message::Close(close_frame_option) => {
                socket.flush().await?;
                return Ok(close_frame_option.map_or_else(
                    || CLOSED_BY_CLIENT_REASON.to_owned(),
                    |close_frame| close_frame.reason.to_string(),
                ));
            }
            Message::Text(_) => return Err(ConnectionError::UnexpectedText),
        }
    }
}

/// The session, and the reporter: the client its key belongs to and the process its `Hello` names.
/// `ip_client_name_option` is the client the address belongs to, `None` in debug builds.
async fn handshake(
    socket: &mut WebSocket,
    state: &CelestiaState,
    ip_client_name_option: Option<&ClientName>,
) -> Result<(Session, Reporter), ConnectionError> {
    let first_message = match receive(socket, HANDSHAKE_TIMEOUT).await? {
        Message::Binary(first_message) => first_message,
        Message::Text(_) => return Err(ConnectionError::UnexpectedText),
        _ => return Err(ConnectionError::Closed),
    };
    let responder = match Responder::read_first_message(&state.celestia_private_key, &first_message)
    {
        Ok(responder) => responder,
        Err(error) => {
            return Err(ConnectionError::Rejected {
                reason: format!("unauthenticated: {error}"),
                frame: first_message,
            });
        }
    };
    let client = match identify(
        &state.clients,
        Service::Celestia,
        responder.client_public_key(),
        ip_client_name_option,
    ) {
        Ok((client_name, _)) => client_name.clone(),
        Err(error) => {
            return Err(ConnectionError::Rejected {
                reason: error.to_string(),
                frame: first_message,
            });
        }
    };
    let Accepted {
        session,
        hello: Hello { process_name },
        second_message,
    } = match responder.finish() {
        Ok(accepted) => accepted,
        Err(CelestiaError::Noise(error)) => return Err(ConnectionError::Noise(error)),
        Err(CelestiaError::Payload(error)) => {
            return Err(ConnectionError::MalformedHello { client, error });
        }
    };
    socket.send(Message::Binary(second_message.into())).await?;
    Ok((
        session,
        Reporter {
            client,
            process_name,
        },
    ))
}

fn timestamp_seconds(nanoseconds: NonZeroU64) -> u32 {
    let seconds = nanoseconds.get() / NANOSECONDS_PER_SECOND;
    u32::try_from(seconds)
        .expect("the clock reads a time after 1970-01-01 00:00:01 and before 2106")
}

fn current_timestamp_seconds() -> u32 {
    timestamp_seconds(get_current_timestamp_nanoseconds())
}

async fn receive(socket: &mut WebSocket, limit: Duration) -> Result<Message, ConnectionError> {
    match timeout(limit, socket.recv()).await {
        Ok(Some(Ok(message))) => Ok(message),
        Ok(Some(Err(error))) => Err(ConnectionError::WebSocket(error)),
        // The client has gone away.
        Ok(None) => Err(ConnectionError::Closed),
        Err(_) => Err(ConnectionError::Timeout(limit)),
    }
}

/// Process-level rows; one per sample in the batch.
const PROCESS_SAMPLES_TABLE: &str = "process_samples";
/// Thread-level rows; one per thread of each sample.
const THREAD_SAMPLES_TABLE: &str = "thread_samples";
/// Latency-report rows; one per ring of each reported window.
const LATENCY_REPORTS_TABLE: &str = "latency_reports";

#[derive(Debug, Serialize, Deserialize, Row)]
struct ProcessSampleRow {
    pub timestamp: u32,
    pub received_at: u32,
    /// The column is `server` in ClickHouse: to a reader of the samples the machine is a server,
    /// though Phanes still knows it as the client that reported them.
    #[serde(rename = "server")]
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

#[derive(Debug, Serialize, Deserialize, Row)]
struct ThreadSampleRow {
    pub timestamp: u32,
    pub received_at: u32,
    /// The column is `server` in ClickHouse; see `ProcessSampleRow`.
    #[serde(rename = "server")]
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

/// One window's latency percentiles for one ring, as stored in `latency_reports`; see
/// `deploy/clickhouse/schema.sql`. `network_*` is `None` for every ring except BBO and for a BBO
/// window that had negative network samples.
#[derive(Debug, Serialize, Deserialize, Row)]
struct LatencyReportRow {
    pub window_start: u32,
    pub window_end: u32,
    pub received_at: u32,
    /// The column is `server` in ClickHouse; see `ProcessSampleRow`.
    #[serde(rename = "server")]
    pub client: String,
    pub process: String,
    pub commit_hash: String,
    pub exchange: String,
    pub underlying_type: String,
    pub market_data_type: String,
    pub sample_count: u32,
    pub provider_p50_nanoseconds: u64,
    pub provider_p90_nanoseconds: u64,
    pub provider_p99_nanoseconds: u64,
    pub provider_p999_nanoseconds: u64,
    pub provider_max_nanoseconds: u64,
    pub provider_wait_p50_nanoseconds: u64,
    pub provider_wait_p90_nanoseconds: u64,
    pub provider_wait_p99_nanoseconds: u64,
    pub provider_wait_p999_nanoseconds: u64,
    pub provider_wait_max_nanoseconds: u64,
    pub provider_decode_p50_nanoseconds: u64,
    pub provider_decode_p90_nanoseconds: u64,
    pub provider_decode_p99_nanoseconds: u64,
    pub provider_decode_p999_nanoseconds: u64,
    pub provider_decode_max_nanoseconds: u64,
    pub provider_parse_p50_nanoseconds: u64,
    pub provider_parse_p90_nanoseconds: u64,
    pub provider_parse_p99_nanoseconds: u64,
    pub provider_parse_p999_nanoseconds: u64,
    pub provider_parse_max_nanoseconds: u64,
    pub provider_queue_p50_nanoseconds: u64,
    pub provider_queue_p90_nanoseconds: u64,
    pub provider_queue_p99_nanoseconds: u64,
    pub provider_queue_p999_nanoseconds: u64,
    pub provider_queue_max_nanoseconds: u64,
    pub transport_p50_nanoseconds: u64,
    pub transport_p90_nanoseconds: u64,
    pub transport_p99_nanoseconds: u64,
    pub transport_p999_nanoseconds: u64,
    pub transport_max_nanoseconds: u64,
    pub internal_p50_nanoseconds: u64,
    pub internal_p90_nanoseconds: u64,
    pub internal_p99_nanoseconds: u64,
    pub internal_p999_nanoseconds: u64,
    pub internal_max_nanoseconds: u64,
    pub strategy_parse_p50_nanoseconds: u64,
    pub strategy_parse_p90_nanoseconds: u64,
    pub strategy_parse_p99_nanoseconds: u64,
    pub strategy_parse_p999_nanoseconds: u64,
    pub strategy_parse_max_nanoseconds: u64,
    pub network_p50_nanoseconds: Option<u64>,
    pub network_p90_nanoseconds: Option<u64>,
    pub network_p99_nanoseconds: Option<u64>,
    pub network_p999_nanoseconds: Option<u64>,
    pub network_max_nanoseconds: Option<u64>,
    pub negative_network_sample_count: u32,
    pub steal_percent: f32,
}

/// Write the process rows, the thread rows and the latency rows, each table only when this batch
/// has rows for it. A failure leaves the batch unacknowledged; the client resends it, and
/// `ReplacingMergeTree` collapses rows written before the failure.
async fn insert_batch(
    irminsul_client: &IrminsulClient,
    reporter: &Reporter,
    batch: &Batch,
) -> Result<(), ClickHouseError> {
    let received_at = current_timestamp_seconds();
    let (process_rows, thread_rows) =
        process_and_thread_rows_from_batch(reporter, batch, received_at);
    if !process_rows.is_empty() {
        irminsul_client
            .insert(PROCESS_SAMPLES_TABLE, &process_rows)
            .await?;
        irminsul_client
            .insert(THREAD_SAMPLES_TABLE, &thread_rows)
            .await?;
    }
    let latency_rows = latency_rows_from_batch(reporter, batch, received_at);
    if !latency_rows.is_empty() {
        irminsul_client
            .insert(LATENCY_REPORTS_TABLE, &latency_rows)
            .await?;
    }
    Ok(())
}

/// A batch belongs to one reporter, so every row carries the same client and process. Process
/// samples keep their order as `sample_index`, which is their position in the batch even when
/// latency reports sit between them; threads keep the sample's index and their own id.
fn process_and_thread_rows_from_batch(
    reporter: &Reporter,
    batch: &Batch,
    received_at: u32,
) -> (Vec<ProcessSampleRow>, Vec<ThreadSampleRow>) {
    let mut process_rows = Vec::with_capacity(batch.samples.len());
    let mut thread_rows = Vec::new();
    for (index, sample) in batch.samples.iter().enumerate() {
        let Sample::Process(sample) = sample else {
            continue;
        };
        let sample_index = u32::try_from(index).expect("a batch has fewer than u32::MAX samples");
        process_rows.push(process_row(
            reporter,
            sample,
            batch.sequence,
            sample_index,
            received_at,
        ));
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
    sample: &ProcessMetrics,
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

/// A latency report belongs to one reporting window of the reporter; it becomes one row per ring
/// that had samples. Rings without samples are absent from the report, and a report with no rings
/// writes nothing.
fn latency_rows_from_batch(
    reporter: &Reporter,
    batch: &Batch,
    received_at: u32,
) -> Vec<LatencyReportRow> {
    let mut rows = Vec::new();
    for sample in &batch.samples {
        let Sample::Latency(report) = sample else {
            continue;
        };
        let window_start = timestamp_seconds(report.window_start_nanoseconds);
        let window_end = timestamp_seconds(report.window_end_nanoseconds);
        for (ring_key, percentiles) in &report.latencies {
            let network_option = percentiles.network;
            rows.push(LatencyReportRow {
                window_start,
                window_end,
                received_at,
                client: reporter.client.as_str().to_owned(),
                process: reporter.process_name.clone(),
                commit_hash: report.commit_hash.clone(),
                exchange: ring_key.exchange.to_string(),
                underlying_type: ring_key.underlying_type.to_string(),
                market_data_type: ring_key.market_data_type.to_string(),
                sample_count: u32::try_from(percentiles.sample_count)
                    .expect("a window has fewer than u32::MAX samples"),
                provider_p50_nanoseconds: percentiles.provider.p50,
                provider_p90_nanoseconds: percentiles.provider.p90,
                provider_p99_nanoseconds: percentiles.provider.p99,
                provider_p999_nanoseconds: percentiles.provider.p999,
                provider_max_nanoseconds: percentiles.provider.max,
                provider_wait_p50_nanoseconds: percentiles.provider_wait.p50,
                provider_wait_p90_nanoseconds: percentiles.provider_wait.p90,
                provider_wait_p99_nanoseconds: percentiles.provider_wait.p99,
                provider_wait_p999_nanoseconds: percentiles.provider_wait.p999,
                provider_wait_max_nanoseconds: percentiles.provider_wait.max,
                provider_decode_p50_nanoseconds: percentiles.provider_decode.p50,
                provider_decode_p90_nanoseconds: percentiles.provider_decode.p90,
                provider_decode_p99_nanoseconds: percentiles.provider_decode.p99,
                provider_decode_p999_nanoseconds: percentiles.provider_decode.p999,
                provider_decode_max_nanoseconds: percentiles.provider_decode.max,
                provider_parse_p50_nanoseconds: percentiles.provider_parse.p50,
                provider_parse_p90_nanoseconds: percentiles.provider_parse.p90,
                provider_parse_p99_nanoseconds: percentiles.provider_parse.p99,
                provider_parse_p999_nanoseconds: percentiles.provider_parse.p999,
                provider_parse_max_nanoseconds: percentiles.provider_parse.max,
                provider_queue_p50_nanoseconds: percentiles.provider_queue.p50,
                provider_queue_p90_nanoseconds: percentiles.provider_queue.p90,
                provider_queue_p99_nanoseconds: percentiles.provider_queue.p99,
                provider_queue_p999_nanoseconds: percentiles.provider_queue.p999,
                provider_queue_max_nanoseconds: percentiles.provider_queue.max,
                transport_p50_nanoseconds: percentiles.transport.p50,
                transport_p90_nanoseconds: percentiles.transport.p90,
                transport_p99_nanoseconds: percentiles.transport.p99,
                transport_p999_nanoseconds: percentiles.transport.p999,
                transport_max_nanoseconds: percentiles.transport.max,
                internal_p50_nanoseconds: percentiles.internal.p50,
                internal_p90_nanoseconds: percentiles.internal.p90,
                internal_p99_nanoseconds: percentiles.internal.p99,
                internal_p999_nanoseconds: percentiles.internal.p999,
                internal_max_nanoseconds: percentiles.internal.max,
                strategy_parse_p50_nanoseconds: percentiles.strategy_parse.p50,
                strategy_parse_p90_nanoseconds: percentiles.strategy_parse.p90,
                strategy_parse_p99_nanoseconds: percentiles.strategy_parse.p99,
                strategy_parse_p999_nanoseconds: percentiles.strategy_parse.p999,
                strategy_parse_max_nanoseconds: percentiles.strategy_parse.max,
                network_p50_nanoseconds: network_option.map(|network| network.p50),
                network_p90_nanoseconds: network_option.map(|network| network.p90),
                network_p99_nanoseconds: network_option.map(|network| network.p99),
                network_p999_nanoseconds: network_option.map(|network| network.p999),
                network_max_nanoseconds: network_option.map(|network| network.max),
                negative_network_sample_count: u32::try_from(
                    percentiles.negative_network_sample_count,
                )
                .expect("a window has fewer than u32::MAX negative network samples"),
                steal_percent: report.steal_percent,
            });
        }
    }
    rows
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use axum::body::Bytes;
    use axum::serve;
    use clickhouse::Row;
    use clickhouse::test::{Mock, handlers};
    use futures::{SinkExt, StreamExt};
    use secrecy::SecretString;
    use serde::Serialize;
    use tokio::net::{TcpListener, TcpStream};
    use tokio::spawn;
    use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
    use tokio_tungstenite::tungstenite::Message as ClientMessage;
    use tokio_tungstenite::tungstenite::protocol::CloseFrame;
    use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
    use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};
    use url::Url;

    use super::*;
    use crate::clients::ClientConfig;
    use crate::clients::tests::test_client;
    use irminsul::{IrminsulClient, IrminsulConfig};
    use layline::celestia::{CELESTIA_PROLOGUE, Initiator};
    use layline::config::LogUrl;
    use layline::noise::{build_initiator, encrypt};
    use layline::testing::{test_keypair, test_latency_report, test_process_metrics};

    /// Long enough for the server task to push after the socket closes.
    const NOTIFICATION_WAIT: Duration = Duration::from_millis(500);
    /// Longer than the Noise tag, so the server attempts decryption.
    const FORGED_FRAME_LENGTH: usize = 64;
    const PING_PAYLOAD: &[u8] = b"heartbeat";
    const CLIENT_NAME: &str = "Osaka";
    const PROCESS_NAME: &str = "market_data_provider";
    /// Arbitrary documentation address (RFC 5737) with no business meaning.
    const CLIENT_IPV4: Ipv4Addr = Ipv4Addr::new(192, 0, 2, 1);

    type ClientSocket = WebSocketStream<MaybeTlsStream<TcpStream>>;

    /// Any row type works for a handler whose only job is to return 200; the request body is not
    /// interpreted here.
    #[derive(Row, Serialize)]
    struct AcceptedRow {
        id: u32,
    }

    fn test_config(mock: &Mock) -> IrminsulConfig {
        IrminsulConfig {
            url: LogUrl(Url::parse(mock.url()).expect("the mock URL parses")),
            database: "phanes".to_owned(),
            user: "phanes".to_owned(),
            password: SecretString::from("secret"),
        }
    }

    fn reporter() -> Reporter {
        Reporter {
            client: ClientName::from(CLIENT_NAME),
            process_name: PROCESS_NAME.to_owned(),
        }
    }

    struct Harness {
        url: String,
        client_private_key: SecretBox<StaticKey>,
        celestia_public_key: SecretBox<StaticKey>,
        notification_receiver: UnboundedReceiver<Notification>,
        mock: Mock,
    }

    async fn harness() -> Harness {
        harness_with_database(true).await
    }

    async fn harness_with_database(healthy: bool) -> Harness {
        harness_with_irminsul(Some(healthy)).await
    }

    async fn harness_without_database() -> Harness {
        harness_with_irminsul(None).await
    }

    async fn harness_with_irminsul(healthy_option: Option<bool>) -> Harness {
        let mock = Mock::new();
        let irminsul_client = match healthy_option {
            Some(healthy) => {
                let database = IrminsulClient::new(&test_config(&mock));
                if healthy {
                    let _control = mock.add(handlers::record_ddl());
                    database.check_health().await;
                }
                Some(Arc::new(database))
            }
            None => None,
        };
        let (celestia_private_key, celestia_public_key) = test_keypair();
        let (client_private_key, client_public_key) = test_keypair();
        let (notification_sender, notification_receiver) = unbounded_channel();
        let client = ClientConfig {
            client_celestia_service_public_key: client_public_key,
            ..test_client(CLIENT_IPV4)
        };
        let clients = Clients::from([(ClientName::from(CLIENT_NAME), client)]);
        let state = Arc::new(CelestiaState::new(
            celestia_private_key,
            Arc::new(clients),
            notification_sender,
            irminsul_client,
        ));
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("test listener binds");
        let address = listener.local_addr().expect("listener has an address");
        spawn(async move { serve(listener, router(state)).await });
        Harness {
            url: format!("ws://{address}{CELESTIA_PATH}"),
            client_private_key,
            celestia_public_key,
            notification_receiver,
            mock,
        }
    }

    impl Harness {
        /// Sends handshake message 1 signed with `client_private_key`.
        async fn start(
            &self,
            client_private_key: &SecretBox<StaticKey>,
        ) -> (ClientSocket, Initiator) {
            let (mut socket, _) = connect_async(self.url.as_str())
                .await
                .expect("client connects");
            let hello = Hello {
                process_name: PROCESS_NAME.to_owned(),
            };
            let (initiator, first_message) =
                Initiator::start(client_private_key, &self.celestia_public_key, &hello)
                    .expect("client starts handshake");
            socket
                .send(ClientMessage::Binary(first_message.into()))
                .await
                .expect("first message is sent");
            (socket, initiator)
        }

        async fn handshake(&self) -> (ClientSocket, Session) {
            let (mut socket, initiator) = self.start(&self.client_private_key).await;
            let Some(Ok(ClientMessage::Binary(second_message))) = socket.next().await else {
                panic!("server should answer the handshake");
            };
            let session = initiator
                .finish(&second_message)
                .expect("client finishes handshake");
            (socket, session)
        }

        /// Completes the handshake and checks the push it triggers, so later checks see only
        /// what happens after the connection.
        async fn connect(&mut self) -> (ClientSocket, Session) {
            let (socket, session) = self.handshake().await;
            assert_eq!(
                self.next_notification().await,
                Some(Notification::CelestiaConnected {
                    reporter: Reporter {
                        client: ClientName::from(CLIENT_NAME),
                        process_name: PROCESS_NAME.to_owned(),
                    },
                })
            );
            (socket, session)
        }

        /// The connection `connect` opened has ended: checks that its loss is pushed for the
        /// right reporter and nothing after it, and returns the reason the push gives.
        async fn loss_reason(&mut self) -> String {
            let notification = self.next_notification().await;
            let Some(Notification::CelestiaDisconnected { reporter, reason }) = notification else {
                panic!("expected the loss to be pushed, got {notification:?}");
            };
            assert_eq!(
                (reporter.client.as_str(), reporter.process_name.as_str()),
                (CLIENT_NAME, PROCESS_NAME)
            );
            assert_eq!(self.next_notification().await, None);
            reason
        }

        async fn assert_disconnected_after(&self, mut socket: ClientSocket, frame: ClientMessage) {
            socket.send(frame).await.expect("frame is sent");
            assert_disconnected(&mut socket).await;
        }

        async fn next_notification(&mut self) -> Option<Notification> {
            timeout(NOTIFICATION_WAIT, self.notification_receiver.recv())
                .await
                .ok()
                .flatten()
        }
    }

    /// The push of a connection the client closed on purpose.
    fn closed(reason: &str) -> Notification {
        Notification::CelestiaClosed {
            reporter: Reporter {
                client: ClientName::from(CLIENT_NAME),
                process_name: PROCESS_NAME.to_owned(),
            },
            reason: reason.to_owned(),
        }
    }

    async fn assert_disconnected(socket: &mut ClientSocket) {
        assert!(matches!(
            socket.next().await,
            None | Some(Ok(ClientMessage::Close(_))) | Some(Err(_))
        ));
    }

    /// Checks the push and returns the rejected frame it carries.
    fn expect_security_event(notification: Option<Notification>) -> Bytes {
        let Some(Notification::Unauthenticated {
            service,
            request,
            suppressed,
            ..
        }) = notification
        else {
            panic!("expected a security event, got {notification:?}");
        };
        assert_eq!((service, suppressed), (Service::Celestia, 0));
        assert_eq!(request.head.uri.path(), CELESTIA_PATH);
        request.payload
    }

    #[tokio::test]
    async fn writes_process_rows_then_thread_rows() {
        let mock = Mock::new();
        let client = IrminsulClient::new(&test_config(&mock));
        let sample = test_process_metrics();
        let process_control = mock.add(handlers::record::<ProcessSampleRow>());
        let thread_control = mock.add(handlers::record::<ThreadSampleRow>());
        insert_batch(
            &client,
            &reporter(),
            &Batch {
                sequence: 7,
                samples: vec![Sample::Process(sample.clone())],
            },
        )
        .await
        .expect("the mock stores both tables");

        let process_rows: Vec<ProcessSampleRow> = process_control.collect().await;
        assert_eq!(process_rows.len(), 1);
        let row = &process_rows[0];
        assert_eq!(row.client, CLIENT_NAME);
        assert_eq!(row.process, PROCESS_NAME);
        assert_eq!(row.sequence, 7);
        assert_eq!(row.sample_index, 0);
        assert_eq!(row.thread_count, sample.threads.len() as u32);
        assert_eq!(
            row.anonymous_memory_bytes,
            u64::from(sample.memory.anonymous_kibibytes) * 1024
        );

        let thread_rows: Vec<ThreadSampleRow> = thread_control.collect().await;
        assert_eq!(thread_rows.len(), sample.threads.len());
        assert!(client.is_healthy());
    }

    /// The samples call the reporting machine a server, unlike the code around them; the insert
    /// must target `server` to match `deploy/clickhouse/schema.sql`.
    #[test]
    fn rows_store_the_client_as_the_server_column() {
        for column_names in [
            ProcessSampleRow::COLUMN_NAMES,
            ThreadSampleRow::COLUMN_NAMES,
            LatencyReportRow::COLUMN_NAMES,
        ] {
            assert!(column_names.contains(&"server"));
            assert!(!column_names.contains(&"client"));
        }
    }

    #[tokio::test]
    async fn multiple_samples_get_increasing_indices() {
        let mock = Mock::new();
        let client = IrminsulClient::new(&test_config(&mock));
        let sample = test_process_metrics();
        let process_control = mock.add(handlers::record::<ProcessSampleRow>());
        let thread_control = mock.add(handlers::record::<ThreadSampleRow>());
        let batch = Batch {
            sequence: 7,
            samples: vec![Sample::Process(sample.clone()), Sample::Process(sample)],
        };
        insert_batch(&client, &reporter(), &batch)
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
        assert!(thread_rows.iter().any(|row| row.sample_index == 1));
    }

    /// A process sample's `sample_index` is its position in the batch, gaps included: latency
    /// reports occupy positions too but produce no process rows, and the index says what the
    /// reporting process sent, not what was stored.
    #[test]
    fn rows_skip_latency_reports_but_keep_their_positions() {
        let batch = Batch {
            sequence: 7,
            samples: vec![
                Sample::Latency(test_latency_report()),
                Sample::Process(test_process_metrics()),
            ],
        };
        let (process_rows, thread_rows) =
            process_and_thread_rows_from_batch(&reporter(), &batch, 0);
        assert_eq!(1, process_rows.len());
        assert_eq!(1, process_rows[0].sample_index);
        assert!(thread_rows.iter().all(|row| row.sample_index == 1));
    }

    /// A latency report must be stored before its batch is acknowledged: a client that gets an ack
    /// never sends it again.
    #[tokio::test]
    async fn stores_a_latency_report_before_acknowledging_it() {
        let mut harness = harness().await;
        let latency_control = harness.mock.add(handlers::record::<LatencyReportRow>());
        let (mut socket, mut session) = harness.connect().await;
        let report = test_latency_report();
        let batch = Batch {
            sequence: 7,
            samples: vec![Sample::Latency(report.clone())],
        };
        let ciphertext = session.encrypt(&batch).expect("client encrypts batch");
        socket
            .send(ClientMessage::Binary(ciphertext.into()))
            .await
            .expect("batch is sent");
        let Some(Ok(ClientMessage::Binary(reply))) = socket.next().await else {
            panic!("server should ack a stored latency report");
        };
        let ack: Ack = session.decrypt(&reply).expect("client decrypts ack");
        assert_eq!(ack, Ack { sequence: 7 });

        let rows: Vec<LatencyReportRow> = latency_control.collect().await;
        assert_eq!(1, rows.len());
        let row = &rows[0];
        assert_eq!(row.window_start, 1_800_000_000);
        assert_eq!(row.window_end, 1_800_000_060);
        assert_eq!(row.client, CLIENT_NAME);
        assert_eq!(row.process, PROCESS_NAME);
        assert_eq!(row.commit_hash, report.commit_hash);
        assert_eq!(row.exchange, "Binance");
        assert_eq!(row.underlying_type, "PERP");
        assert_eq!(row.market_data_type, "BBO");
        assert_eq!(row.sample_count, 10);
        assert_eq!(row.provider_p50_nanoseconds, 1_000);
        assert_eq!(row.provider_p90_nanoseconds, 2_000);
        assert_eq!(row.provider_p99_nanoseconds, 3_000);
        assert_eq!(row.provider_p999_nanoseconds, 4_000);
        assert_eq!(row.provider_max_nanoseconds, 5_000);
        assert_eq!(row.transport_p50_nanoseconds, 1_000);
        assert_eq!(row.internal_max_nanoseconds, 5_000);
        assert_eq!(row.strategy_parse_p999_nanoseconds, 4_000);
        assert_eq!(row.network_p50_nanoseconds, Some(1_000));
        assert_eq!(row.network_max_nanoseconds, Some(5_000));
        assert_eq!(row.negative_network_sample_count, 0);
        assert_eq!(row.steal_percent, 25.0);
        assert!(row.received_at > 0);

        socket.close(None).await.expect("client closes");
        assert_eq!(
            harness.next_notification().await,
            Some(closed(CLOSED_BY_CLIENT_REASON))
        );
    }

    #[tokio::test]
    async fn a_report_without_network_stores_null_network_columns() {
        let mock = Mock::new();
        let client = IrminsulClient::new(&test_config(&mock));
        let latency_control = mock.add(handlers::record::<LatencyReportRow>());
        let mut report = test_latency_report();
        for percentiles in report.latencies.values_mut() {
            percentiles.network = None;
        }
        let batch = Batch {
            sequence: 7,
            samples: vec![Sample::Latency(report)],
        };
        insert_batch(&client, &reporter(), &batch)
            .await
            .expect("the mock stores the latency row");

        let rows: Vec<LatencyReportRow> = latency_control.collect().await;
        assert_eq!(1, rows.len());
        assert_eq!(None, rows[0].network_p50_nanoseconds);
        assert_eq!(None, rows[0].network_max_nanoseconds);
    }

    #[tokio::test]
    async fn a_mixed_batch_stores_process_and_latency_rows() {
        let mut harness = harness().await;
        let process_control = harness.mock.add(handlers::record::<ProcessSampleRow>());
        let thread_control = harness.mock.add(handlers::record::<ThreadSampleRow>());
        let latency_control = harness.mock.add(handlers::record::<LatencyReportRow>());
        let (mut socket, mut session) = harness.connect().await;
        let batch = Batch {
            sequence: 7,
            samples: vec![
                Sample::Process(test_process_metrics()),
                Sample::Latency(test_latency_report()),
            ],
        };
        let ciphertext = session.encrypt(&batch).expect("client encrypts batch");
        socket
            .send(ClientMessage::Binary(ciphertext.into()))
            .await
            .expect("batch is sent");
        let Some(Ok(ClientMessage::Binary(reply))) = socket.next().await else {
            panic!("server should ack a mixed batch");
        };
        let ack: Ack = session.decrypt(&reply).expect("client decrypts ack");
        assert_eq!(ack, Ack { sequence: 7 });

        let process_rows: Vec<ProcessSampleRow> = process_control.collect().await;
        assert_eq!(1, process_rows.len());
        let thread_rows: Vec<ThreadSampleRow> = thread_control.collect().await;
        assert_eq!(test_process_metrics().threads.len(), thread_rows.len());
        let latency_rows: Vec<LatencyReportRow> = latency_control.collect().await;
        assert_eq!(1, latency_rows.len());

        socket.close(None).await.expect("client closes");
        assert_eq!(
            harness.next_notification().await,
            Some(closed(CLOSED_BY_CLIENT_REASON))
        );
    }

    /// The insert must finish before the ack: a failed latency insert is a runtime error like any
    /// other, not a lost link, so the client resends the batch.
    #[tokio::test]
    async fn a_failed_latency_insert_does_not_ack() {
        let mut harness = harness().await;
        let _control = harness.mock.add(handlers::failure(
            clickhouse::test::status::INTERNAL_SERVER_ERROR,
        ));
        let (mut socket, mut session) = harness.connect().await;
        let batch = Batch {
            sequence: 7,
            samples: vec![Sample::Latency(test_latency_report())],
        };
        let ciphertext = session.encrypt(&batch).expect("client encrypts batch");
        socket
            .send(ClientMessage::Binary(ciphertext.into()))
            .await
            .expect("batch is sent");
        assert_disconnected(&mut socket).await;
        assert_eq!(
            harness.next_notification().await,
            None,
            "a database failure is not a lost link"
        );
    }

    #[tokio::test]
    async fn a_failed_process_insert_leaves_the_client_unhealthy() {
        let mock = Mock::new();
        let client = IrminsulClient::new(&test_config(&mock));
        let _control = mock.add(handlers::failure(
            clickhouse::test::status::INTERNAL_SERVER_ERROR,
        ));
        let batch = Batch {
            sequence: 7,
            samples: vec![Sample::Process(test_process_metrics())],
        };
        assert!(insert_batch(&client, &reporter(), &batch).await.is_err());
        assert!(!client.is_healthy());
    }

    #[tokio::test]
    async fn batches_are_acknowledged() {
        let mut harness = harness().await;
        for _ in 0..4 {
            let _control = harness.mock.add(handlers::provide::<AcceptedRow>([]));
        }
        let (mut socket, mut session) = harness.connect().await;
        for sequence in [7, 8] {
            let batch = Batch {
                sequence,
                samples: vec![Sample::Process(test_process_metrics())],
            };
            let ciphertext = session.encrypt(&batch).expect("client encrypts batch");
            socket
                .send(ClientMessage::Binary(ciphertext.into()))
                .await
                .expect("batch is sent");
            let Some(Ok(ClientMessage::Binary(reply))) = socket.next().await else {
                panic!("server should ack the batch");
            };
            let ack: Ack = session.decrypt(&reply).expect("client decrypts ack");
            assert_eq!(ack, Ack { sequence });
        }
        socket.close(None).await.expect("client closes");
        assert_eq!(
            harness.next_notification().await,
            Some(closed(CLOSED_BY_CLIENT_REASON))
        );
    }

    #[tokio::test]
    async fn batches_are_acknowledged_without_a_database() {
        let mut harness = harness_without_database().await;
        let (mut socket, mut session) = harness.connect().await;
        let batch = Batch {
            sequence: 7,
            samples: vec![Sample::Process(test_process_metrics())],
        };
        let ciphertext = session.encrypt(&batch).expect("client encrypts batch");
        socket
            .send(ClientMessage::Binary(ciphertext.into()))
            .await
            .expect("batch is sent");
        let Some(Ok(ClientMessage::Binary(reply))) = socket.next().await else {
            panic!("server should ack the batch without a database");
        };
        let ack: Ack = session.decrypt(&reply).expect("client decrypts ack");
        assert_eq!(ack, Ack { sequence: 7 });
        socket.close(None).await.expect("client closes");
        assert_eq!(
            harness.next_notification().await,
            Some(closed(CLOSED_BY_CLIENT_REASON))
        );
    }

    #[tokio::test]
    async fn database_failure_does_not_ack_or_push_a_loss() {
        let mut harness = harness().await;
        let _control = harness.mock.add(handlers::failure(
            clickhouse::test::status::INTERNAL_SERVER_ERROR,
        ));
        let (mut socket, mut session) = harness.connect().await;
        let batch = Batch {
            sequence: 7,
            samples: vec![Sample::Process(test_process_metrics())],
        };
        let ciphertext = session.encrypt(&batch).expect("client encrypts batch");
        socket
            .send(ClientMessage::Binary(ciphertext.into()))
            .await
            .expect("batch is sent");
        assert_disconnected(&mut socket).await;
        assert_eq!(
            harness.next_notification().await,
            None,
            "a database failure is not a lost link"
        );
    }

    #[tokio::test]
    async fn unhealthy_database_rejects_the_websocket() {
        let harness = harness_with_database(false).await;
        let error = connect_async(harness.url.as_str())
            .await
            .expect_err("the database is unhealthy");
        let tokio_tungstenite::tungstenite::Error::Http(response) = error else {
            panic!("expected an HTTP rejection, got {error:?}");
        };
        assert_eq!(response.status().as_u16(), 503);
    }

    #[tokio::test]
    async fn ping_is_answered_with_pong() {
        let mut harness = harness().await;
        let (mut socket, _) = harness.connect().await;
        socket
            .send(ClientMessage::Ping(PING_PAYLOAD.into()))
            .await
            .expect("ping is sent");
        let Some(Ok(ClientMessage::Pong(payload))) = socket.next().await else {
            panic!("server should answer the ping");
        };
        assert_eq!(payload.as_ref(), PING_PAYLOAD);
    }

    #[tokio::test]
    async fn close_is_echoed() {
        let mut harness = harness().await;
        let (mut socket, _) = harness.connect().await;
        socket
            .send(ClientMessage::Close(None))
            .await
            .expect("close is sent");
        assert!(matches!(
            socket.next().await,
            Some(Ok(ClientMessage::Close(None)))
        ));
        assert_eq!(
            harness.next_notification().await,
            Some(closed(CLOSED_BY_CLIENT_REASON))
        );
    }

    #[tokio::test]
    async fn close_reason_is_pushed() {
        let mut harness = harness().await;
        let (mut socket, _) = harness.connect().await;
        let close_frame = CloseFrame {
            code: CloseCode::Normal,
            reason: "SIGINT".into(),
        };
        socket
            .close(Some(close_frame))
            .await
            .expect("client closes");
        assert_eq!(harness.next_notification().await, Some(closed("SIGINT")));
    }

    /// A link that died without Phanes noticing: the reporter connects again, and the phone reads
    /// neither a connect nor the old connection's loss; a reconnect this quick is not pushed at all.
    #[tokio::test]
    async fn new_connection_replaces_the_old_one_quietly() {
        let mut harness = harness().await;
        let (mut old_socket, _) = harness.connect().await;
        let (mut new_socket, _) = harness.handshake().await;
        assert_disconnected(&mut old_socket).await;
        assert_eq!(harness.next_notification().await, None);
        // The new connection is the registered one, so its own end is pushed as usual.
        new_socket.close(None).await.expect("client closes");
        assert_eq!(
            harness.next_notification().await,
            Some(closed(CLOSED_BY_CLIENT_REASON))
        );
    }

    /// A connection that ends and comes back within `DISCONNECT_NOTIFY_DELAY` pushes nothing: the
    /// loss is canceled and the reconnect replaces it.
    #[tokio::test]
    async fn quick_reconnect_cancels_the_loss_and_skips_the_connect_push() {
        let mut harness = harness().await;
        let (socket, _) = harness.connect().await;
        drop(socket);
        sleep(Duration::from_millis(10)).await;
        let (new_socket, _) = harness.handshake().await;
        assert_eq!(harness.next_notification().await, None);
        drop(new_socket);
    }

    #[test]
    fn reconnect_is_pushed_only_after_a_long_enough_silence() {
        let reporter = Reporter {
            client: ClientName::from(CLIENT_NAME),
            process_name: PROCESS_NAME.to_owned(),
        };
        let short_silence = RECONNECT_PUSH_MIN_SILENCE - Duration::from_millis(1);
        assert_eq!(
            reconnect_notification(reporter.clone(), short_silence),
            None
        );
        assert_eq!(
            reconnect_notification(reporter, RECONNECT_PUSH_MIN_SILENCE),
            Some(Notification::CelestiaReconnected {
                reporter: Reporter {
                    client: ClientName::from(CLIENT_NAME),
                    process_name: PROCESS_NAME.to_owned(),
                },
                silence: RECONNECT_PUSH_MIN_SILENCE,
            })
        );
    }

    #[tokio::test]
    async fn dropped_connection_is_notified_as_lost() {
        let mut harness = harness().await;
        let (socket, _) = harness.connect().await;
        drop(socket);
        // A socket gone without a close frame is a websocket error, not a clean close.
        let reason = harness.loss_reason().await;
        assert!(reason.starts_with("websocket:"), "{reason}");
    }

    #[tokio::test]
    async fn key_of_no_client_ends_the_connection_and_notifies() {
        let mut harness = harness().await;
        let (impostor_private_key, _) = test_keypair();
        let (mut socket, _) = harness.start(&impostor_private_key).await;
        assert_disconnected(&mut socket).await;
        let frame = expect_security_event(harness.next_notification().await);
        assert!(!frame.is_empty());
    }

    #[test]
    fn reporter_prints_as_client_slash_process() {
        let reporter = Reporter {
            client: ClientName::from(CLIENT_NAME),
            process_name: PROCESS_NAME.to_owned(),
        };
        assert_eq!(reporter.to_string(), "Osaka/market_data_provider");
    }

    /// A known client whose first message carries no `Hello` is a bug on its side, not an attack.
    #[tokio::test]
    async fn first_message_without_a_hello_ends_the_connection_quietly() {
        let mut harness = harness().await;
        let (mut socket, _) = connect_async(harness.url.as_str())
            .await
            .expect("client connects");
        let mut state = build_initiator(
            CELESTIA_PROLOGUE,
            &harness.client_private_key,
            &harness.celestia_public_key,
        )
        .expect("initiator builds");
        let first_message = encrypt(&mut state, &[]).expect("empty message 1 encrypts");
        socket
            .send(ClientMessage::Binary(first_message.into()))
            .await
            .expect("first message is sent");
        assert_disconnected(&mut socket).await;
        assert_eq!(harness.next_notification().await, None);
    }

    #[tokio::test]
    async fn forged_frame_ends_the_connection_and_notifies() {
        let mut harness = harness().await;
        let (socket, _) = harness.connect().await;
        let forged_frame = vec![0u8; FORGED_FRAME_LENGTH];
        let forged = ClientMessage::Binary(forged_frame.clone().into());
        harness.assert_disconnected_after(socket, forged).await;
        let frame = expect_security_event(harness.next_notification().await);
        assert_eq!(frame.as_ref(), forged_frame.as_slice());
        let reason = harness.loss_reason().await;
        assert!(reason.starts_with("frame failed decryption"), "{reason}");
    }

    #[tokio::test]
    async fn text_frame_ends_the_connection_without_a_security_event() {
        let mut harness = harness().await;
        let (socket, _) = harness.connect().await;
        harness
            .assert_disconnected_after(socket, ClientMessage::Text("hello".into()))
            .await;
        assert_eq!(
            harness.loss_reason().await,
            ConnectionError::UnexpectedText.to_string()
        );
    }

    #[tokio::test]
    async fn malformed_payload_ends_the_connection_without_a_security_event() {
        let mut harness = harness().await;
        let (socket, mut session) = harness.connect().await;
        let not_a_batch = session
            .encrypt(&Ack { sequence: 1 })
            .expect("client encrypts");
        harness
            .assert_disconnected_after(socket, ClientMessage::Binary(not_a_batch.into()))
            .await;
        let reason = harness.loss_reason().await;
        assert!(reason.starts_with("payload:"), "{reason}");
    }
}
