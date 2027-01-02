//! Binance private user data streams and order entry sessions running on Hot Core 2.
//!
//! Only the `UnderlyingType` slices (`Spot` and/or `Perpetual`) actually present in the strategy's
//! configured topics are started. Slow operations (DNS resolution, Gnosis key fetch and listenKey
//! HTTP requests) run via the housekeeping runtime / async HTTP client without blocking other active
//! streams.

mod endpoint;
mod listen_key;
mod order_entry;
mod signing;
mod user_data;

use std::collections::HashSet;
use std::fmt::Display;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use anyhow::Result;
use tokio::runtime::Handle;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::task::JoinHandle;
use tokio::time::sleep;
use tracing::{info, warn};

use crate::protocol::{ExecutionEvent, OrderCommand};
pub(crate) use endpoint::{CONNECTED_APIS, order_rate_limiter};
use layline::backoff::exponential_backoff;
use layline::gnosis::binance::BinanceApiKey;
use layline::gnosis::client::GnosisClient;
use layline::time::RealClock;
use layline::types::UnderlyingType;
use layline::websocket::{Heartbeat, Keepalive, Message, TungsteniteClient};
use listen_key::HttpListenKeySource;
pub(crate) use order_entry::BinanceOrderEntry;
use user_data::{FuturesUserDataStream, SpotUserDataStream};

/// Abstraction over Phanes Gnosis key retrieval so Core 2 startup is testable without HTTP/Noise.
pub(crate) trait BinanceKeyProvider: Send + Sync + 'static {
    fn fetch_binance_key(&self, demo: bool) -> impl Future<Output = Result<BinanceApiKey>> + Send;
}

impl BinanceKeyProvider for GnosisClient {
    async fn fetch_binance_key(&self, demo: bool) -> Result<BinanceApiKey> {
        self.fetch(demo).await
    }
}

pub(super) const RECONNECT_FIRST_RETRY_DELAY: Duration = Duration::from_secs(1);
pub(super) const RECONNECT_MAX_RETRY_DELAY: Duration = Duration::from_secs(60);

// Binance's Spot WebSocket API documents regular WebSocket ping frames as a valid connectivity
// check and sends its own ping every 20 seconds:
// https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-api.md
// The USDⓈ-M user data stream uses the same WebSocket control frames:
// https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/user-data-streams
pub(super) const HEARTBEAT: Heartbeat = Heartbeat {
    ping_after_idle: Duration::from_secs(10),
    dead_after_silence: Duration::from_secs(30),
    close_timeout: Duration::from_secs(2),
    connect_timeout: Duration::from_secs(10),
    keepalive: Keepalive::PingFrame,
};

pub(super) fn log_received_message(stream: impl Display, message: Message) {
    match message {
        Message::Text(text) => info!("received Binance {stream} message: {text}"),
        Message::Binary(bytes) => {
            let byte_count = bytes.len();
            info!("received Binance {stream} binary message: {byte_count} bytes");
        }
        _ => {
            unreachable!("WebSocketConnection::next_message returns only Text or Binary frames");
        }
    }
}

/// Fetches the Binance trading Gnosis from Phanes, retrying with exponential backoff if Phanes is
/// temporarily unreachable at startup.
pub(crate) async fn fetch_binance_key_with_retry(
    key_provider: &impl BinanceKeyProvider,
    demo: bool,
) -> BinanceApiKey {
    let mut attempts = 0u32;
    loop {
        match key_provider.fetch_binance_key(demo).await {
            Ok(api_key) => {
                info!("fetched the Binance trading gnosis");
                return api_key;
            }
            Err(error) => {
                attempts = attempts.saturating_add(1);
                let delay = exponential_backoff(
                    attempts,
                    RECONNECT_FIRST_RETRY_DELAY,
                    RECONNECT_MAX_RETRY_DELAY,
                );
                warn!("failed to fetch Binance trading gnosis, retrying in {delay:?}: {error:#}");
                sleep(delay).await;
            }
        }
    }
}

/// Spawns the configured Binance user-data streams (`Spot` and/or `Perpetual`) on the current
/// Core 2 runtime, offloading DNS lookups to `housekeeping_runtime`.
pub(crate) fn spawn_user_data_streams(
    underlying_types: &HashSet<UnderlyingType>,
    demo: bool,
    api_key: &BinanceApiKey,
    housekeeping_runtime: &Handle,
) -> Vec<JoinHandle<()>> {
    let mut tasks = Vec::new();
    for underlying_type in underlying_types {
        match underlying_type {
            UnderlyingType::Spot => {
                let stream = SpotUserDataStream::new(
                    TungsteniteClient::with_background_runtime(housekeeping_runtime.clone()),
                    HEARTBEAT,
                    api_key.clone(),
                    demo,
                    RealClock,
                );
                tasks.push(tokio::spawn(stream.run()));
            }
            UnderlyingType::Perpetual => {
                let stream = FuturesUserDataStream::new(
                    TungsteniteClient::with_background_runtime(housekeeping_runtime.clone()),
                    HEARTBEAT,
                    HttpListenKeySource::new(demo),
                    api_key.api_key(),
                    demo,
                    RealClock,
                );
                tasks.push(tokio::spawn(stream.run()));
            }
        }
    }
    tasks
}

/// Spawns one Binance market's order-entry session on the current Core 2 runtime.
pub(crate) fn spawn_order_entry(
    underlying_type: UnderlyingType,
    demo: bool,
    api_key: BinanceApiKey,
    housekeeping_runtime: Handle,
    connected_flag: Arc<AtomicBool>,
    commands: UnboundedReceiver<OrderCommand>,
    emit_event: impl Fn(ExecutionEvent) + Send + Sync + 'static,
) -> JoinHandle<()> {
    let order_entry = BinanceOrderEntry::new(
        TungsteniteClient::with_background_runtime(housekeeping_runtime),
        api_key,
        underlying_type,
        demo,
        RealClock,
        connected_flag,
    );
    tokio::spawn(order_entry.run(commands, emit_event))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use anyhow::bail;
    use serde_json::from_str;

    use super::*;

    struct FlakyKeyProvider {
        calls: AtomicUsize,
    }

    impl BinanceKeyProvider for FlakyKeyProvider {
        async fn fetch_binance_key(&self, _demo: bool) -> anyhow::Result<BinanceApiKey> {
            if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                bail!("temporary network failure");
            }
            Ok(
                from_str(r#"{"api_key":"test-api-key","secret_key":"test-secret-key"}"#)
                    .expect("test key parses"),
            )
        }
    }

    #[tokio::test(start_paused = true)]
    async fn fetch_binance_key_retries_on_transient_failure() {
        let provider = FlakyKeyProvider {
            calls: AtomicUsize::new(0),
        };
        let _key = fetch_binance_key_with_retry(&provider, true).await;
        assert_eq!(2, provider.calls.load(Ordering::SeqCst));
    }
}
