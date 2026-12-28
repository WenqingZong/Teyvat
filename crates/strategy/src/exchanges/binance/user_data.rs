//! Binance private user data streams: spot through the WebSocket API and USDⓈ-M futures through
//! a listenKey. Received messages are logged as temporary scaffold output until parsing lands.

use std::time::Duration;

use anyhow::{Context, Error, Result, bail};
use secrecy::{ExposeSecret, SecretString};
use serde_json::Value;
use tokio::time::{MissedTickBehavior, interval, sleep, timeout};
use tracing::{info, warn};

use super::endpoint::{
    FUTURES_STREAM_DEMO, FUTURES_STREAM_LIVE, SPOT_WS_API_DEMO, SPOT_WS_API_LIVE,
};
use super::listen_key::ListenKeySource;
use super::signing::{SPOT_SUBSCRIBE_METHOD, SPOT_SUBSCRIBE_REQUEST_ID, spot_subscribe_request};
use super::{RECONNECT_FIRST_RETRY_DELAY, RECONNECT_MAX_RETRY_DELAY};
use layline::backoff::exponential_backoff;
use layline::gnosis::binance::BinanceApiKey;
use layline::http::REQUEST_TIMEOUT;
use layline::time::Clock;
use layline::websocket::{
    Heartbeat, Message, WebSocketClient, WebSocketConnection, WebSocketTarget,
};

const LISTEN_KEY_RENEWAL_INTERVAL: Duration = Duration::from_secs(30 * 60);

fn spot_ws_api_url(demo: bool) -> &'static str {
    if demo {
        SPOT_WS_API_DEMO
    } else {
        SPOT_WS_API_LIVE
    }
}

fn futures_stream_target(demo: bool, listen_key: &SecretString) -> WebSocketTarget {
    let base = if demo {
        FUTURES_STREAM_DEMO
    } else {
        FUTURES_STREAM_LIVE
    };
    let listen_key = listen_key.expose_secret();
    let url = format!("{base}{listen_key}");
    let log_url = format!("{base}<redacted>");
    WebSocketTarget::redacted(url, log_url)
}

pub(super) struct SpotUserDataStream<WebSocket, TimeSource> {
    connection: WebSocketConnection<WebSocket>,
    api_key: BinanceApiKey,
    demo: bool,
    clock: TimeSource,
}

impl<WebSocket, TimeSource> SpotUserDataStream<WebSocket, TimeSource>
where
    WebSocket: WebSocketClient,
    TimeSource: Clock + Clone + Send + 'static,
{
    pub(super) fn new(
        client: WebSocket,
        heartbeat: Heartbeat,
        api_key: BinanceApiKey,
        demo: bool,
        clock: TimeSource,
    ) -> Self {
        Self {
            connection: WebSocketConnection::new(client, heartbeat),
            api_key,
            demo,
            clock,
        }
    }

    pub(super) async fn connect(&mut self) -> Result<()> {
        let url = spot_ws_api_url(self.demo);
        info!("connecting Binance spot user data stream to {url}");
        let target = WebSocketTarget::new(url);
        self.connection.connect(&target, None).await?;
        let request = spot_subscribe_request(
            &self.api_key.api_key(),
            &self.api_key.secret_key(),
            self.clock.now(),
        )?;
        // The params carry the API key and signature, so only the method and id are logged.
        info!(
            "sending Binance spot user data subscription request: method={SPOT_SUBSCRIBE_METHOD}, id={SPOT_SUBSCRIBE_REQUEST_ID}, params redacted"
        );
        self.connection.send_text(request).await?;
        timeout(REQUEST_TIMEOUT, self.wait_for_subscription())
            .await
            .context("timed out waiting for the Binance spot user data subscription")??;
        info!("Binance spot user data stream subscribed");
        Ok(())
    }

    async fn wait_for_subscription(&mut self) -> Result<()> {
        loop {
            let received = self.connection.next_message(&self.clock).await?;
            let Message::Text(text) = received.message else {
                continue;
            };
            let value: Value = serde_json::from_str(text.as_str())
                .context("Binance spot user data sent invalid JSON")?;
            if value.get("id").and_then(Value::as_str) != Some(SPOT_SUBSCRIBE_REQUEST_ID) {
                continue;
            }
            let status = value
                .get("status")
                .and_then(Value::as_u64)
                .context("Binance spot user data subscription response has no status")?;
            if status != 200 {
                bail!("Binance refused the spot user data subscription: {status}");
            }
            return Ok(());
        }
    }

    async fn read_until_lost(&mut self) -> Error {
        loop {
            match self.connection.next_message(&self.clock).await {
                Ok(received) => match received.message {
                    Message::Text(text) => {
                        info!("received Binance spot user data message: {text}");
                    }
                    Message::Binary(bytes) => {
                        let byte_count = bytes.len();
                        info!("received Binance spot user data binary message: {byte_count} bytes");
                    }
                    _ => {
                        unreachable!(
                            "WebSocketConnection::next_message returns only Text or Binary frames"
                        );
                    }
                },
                Err(error) => return error,
            }
        }
    }

    /// Connects (retrying on startup failures) and maintains the stream across disconnections.
    pub(super) async fn run(mut self) {
        self.connect_with_retry(true).await;
        loop {
            let error = self.read_until_lost().await;
            warn!("Binance spot user data stream disconnected: {error:#}; reconnecting");
            self.connect_with_retry(false).await;
        }
    }

    async fn connect_with_retry(&mut self, is_initial: bool) {
        let mut attempts = if is_initial {
            match self.connect().await {
                Ok(()) => return,
                Err(error) => {
                    warn!("initial Binance spot user data connect failed: {error:#}");
                    1
                }
            }
        } else {
            1
        };
        loop {
            let delay = exponential_backoff(
                attempts,
                RECONNECT_FIRST_RETRY_DELAY,
                RECONNECT_MAX_RETRY_DELAY,
            );
            info!("reconnecting Binance spot user data stream (attempt {attempts}) in {delay:?}");
            sleep(delay).await;
            match self.connect().await {
                Ok(()) => {
                    info!("Binance spot user data stream connected");
                    return;
                }
                Err(error) => {
                    warn!("Binance spot user data stream connect failed: {error:#}");
                    attempts = attempts.saturating_add(1);
                }
            }
        }
    }
}

pub(super) struct FuturesUserDataStream<WebSocket, ListenKeys, TimeSource> {
    connection: WebSocketConnection<WebSocket>,
    api_key: SecretString,
    listen_keys: ListenKeys,
    demo: bool,
    clock: TimeSource,
}

impl<WebSocket, ListenKeys, TimeSource> FuturesUserDataStream<WebSocket, ListenKeys, TimeSource>
where
    WebSocket: WebSocketClient + 'static,
    ListenKeys: ListenKeySource + 'static,
    TimeSource: Clock + Clone + Send + 'static,
{
    pub(super) fn new(
        client: WebSocket,
        heartbeat: Heartbeat,
        listen_keys: ListenKeys,
        api_key: SecretString,
        demo: bool,
        clock: TimeSource,
    ) -> Self {
        Self {
            connection: WebSocketConnection::new(client, heartbeat),
            api_key,
            listen_keys,
            demo,
            clock,
        }
    }

    pub(super) async fn connect(&mut self) -> Result<()> {
        let listen_key = self.listen_keys.create(&self.api_key).await?;
        let target = futures_stream_target(self.demo, &listen_key);
        let log_url = target.log_url();
        info!("connecting Binance futures user data stream to {log_url}");
        self.connection.connect(&target, None).await?;
        info!("Binance futures user data stream subscribed");
        Ok(())
    }

    async fn renew(&self) -> Result<()> {
        self.listen_keys.renew(&self.api_key).await
    }

    async fn read_or_renew(&mut self, renewal: &mut tokio::time::Interval) -> Result<()> {
        loop {
            let message_result_option = tokio::select! {
                message_result = self.connection.next_message(&self.clock) => Some(message_result),
                _ = renewal.tick() => None,
            };
            match message_result_option {
                Some(Ok(received)) => match received.message {
                    Message::Text(text) => {
                        info!("received Binance futures user data message: {text}");
                    }
                    Message::Binary(bytes) => {
                        let byte_count = bytes.len();
                        info!(
                            "received Binance futures user data binary message: {byte_count} bytes"
                        );
                    }
                    _ => {
                        unreachable!(
                            "WebSocketConnection::next_message returns only Text or Binary frames"
                        );
                    }
                },
                Some(Err(error)) => return Err(error),
                None => {
                    self.renew().await?;
                }
            }
        }
    }

    async fn connect_with_retry(&mut self, is_initial: bool) {
        let mut attempts = if is_initial {
            match self.connect().await {
                Ok(()) => return,
                Err(error) => {
                    warn!("initial Binance futures user data connect failed: {error:#}");
                    1
                }
            }
        } else {
            1
        };
        loop {
            let delay = exponential_backoff(
                attempts,
                RECONNECT_FIRST_RETRY_DELAY,
                RECONNECT_MAX_RETRY_DELAY,
            );
            info!(
                "reconnecting Binance futures user data stream (attempt {attempts}) in {delay:?}"
            );
            sleep(delay).await;
            match self.connect().await {
                Ok(()) => {
                    info!("Binance futures user data stream connected");
                    return;
                }
                Err(error) => {
                    warn!("Binance futures user data stream connect failed: {error:#}");
                    attempts = attempts.saturating_add(1);
                }
            }
        }
    }

    /// Connects (retrying on startup failures) and maintains the stream across disconnections.
    pub(super) async fn run(mut self) {
        self.connect_with_retry(true).await;
        loop {
            let mut renewal = interval(LISTEN_KEY_RENEWAL_INTERVAL);
            renewal.set_missed_tick_behavior(MissedTickBehavior::Delay);
            renewal.tick().await;
            if let Err(error) = self.read_or_renew(&mut renewal).await {
                warn!("Binance futures user data stream disconnected: {error:#}; reconnecting");
            }
            self.connect_with_retry(false).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use serde_json::{Value, from_str};

    use super::super::listen_key::ListenKeySource;
    use super::*;
    use layline::testing::MockClock;
    use layline::websocket::testing::mock_websocket;

    const NOW_NANOSECONDS: NonZeroU64 =
        NonZeroU64::new(1_792_800_000_000_000_000).expect("not zero");

    fn test_api_key() -> BinanceApiKey {
        from_str(r#"{"api_key":"test-api-key","secret_key":"test-secret-key"}"#)
            .expect("the test key parses")
    }

    #[test]
    fn spot_urls_and_redacted_futures_target() {
        assert_eq!(SPOT_WS_API_DEMO, spot_ws_api_url(true));
        assert_eq!(SPOT_WS_API_LIVE, spot_ws_api_url(false));
        let listen_key = SecretString::from("listen-key".to_owned());
        let target = futures_stream_target(true, &listen_key);
        assert!(target.url().ends_with("/private/ws/listen-key"));
        assert!(target.log_url().ends_with("/private/ws/<redacted>"));
        assert!(!target.log_url().contains("listen-key"));
    }

    #[tokio::test(start_paused = true)]
    async fn spot_user_data_subscribes_logs_messages_and_reconnects() {
        let clock = MockClock::new(NOW_NANOSECONDS);
        let (client, venue) = mock_websocket(clock.clone());
        let subscriptions = Arc::new(AtomicUsize::new(0));
        let subscription_counter = Arc::clone(&subscriptions);
        venue.respond_with(Arc::new(move |message| {
            let Message::Text(text) = message else {
                return None;
            };
            let request: Value = from_str(text.as_str()).ok()?;
            if request.get("method").and_then(Value::as_str)
                != Some("userDataStream.subscribe.signature")
            {
                return None;
            }
            subscription_counter.fetch_add(1, Ordering::SeqCst);
            Some(Message::text(
                r#"{"id":"1","status":200,"result":{"subscriptionId":0}}"#,
            ))
        }));
        let spot =
            SpotUserDataStream::new(client, super::super::HEARTBEAT, test_api_key(), true, clock);
        let task = tokio::spawn(spot.run());
        for _ in 0..50 {
            if subscriptions.load(Ordering::SeqCst) >= 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(1, subscriptions.load(Ordering::SeqCst));
        let mut first_connection = venue.expect_connection();
        let Message::Text(text) = first_connection.expect_received() else {
            panic!("the subscription request is text");
        };
        let request: Value = from_str(text.as_str()).expect("the request is JSON");
        assert_eq!(
            Some("test-api-key"),
            request.pointer("/params/apiKey").and_then(Value::as_str)
        );

        first_connection.send(Message::text(r#"{"e":"executionReport"}"#));
        tokio::task::yield_now().await;
        first_connection.break_read();
        tokio::time::sleep(Duration::from_secs(2)).await;
        for _ in 0..100 {
            if subscriptions.load(Ordering::SeqCst) >= 2 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(2, subscriptions.load(Ordering::SeqCst));
        let second_connection = venue.expect_connection();
        assert_eq!(SPOT_WS_API_DEMO, second_connection.url);
        task.abort();
    }

    struct CountingListenKeySource {
        creates: Arc<AtomicUsize>,
        renews: Arc<AtomicUsize>,
    }

    impl ListenKeySource for CountingListenKeySource {
        async fn create(&self, _api_key: &SecretString) -> Result<SecretString> {
            let count = self.creates.fetch_add(1, Ordering::SeqCst);
            if count == 0 {
                bail!("transient startup error");
            }
            Ok(SecretString::from("listen-key".to_owned()))
        }

        async fn renew(&self, _api_key: &SecretString) -> Result<()> {
            self.renews.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn futures_user_data_retries_initial_connect_renews_and_reconnects() {
        let clock = MockClock::new(NOW_NANOSECONDS);
        let (client, venue) = mock_websocket(clock.clone());
        venue.respond_with(Arc::new(|message| match message {
            Message::Ping(payload) => Some(Message::Pong(payload.clone())),
            _ => None,
        }));
        let creates = Arc::new(AtomicUsize::new(0));
        let renews = Arc::new(AtomicUsize::new(0));
        let futures = FuturesUserDataStream::new(
            client,
            super::super::HEARTBEAT,
            CountingListenKeySource {
                creates: Arc::clone(&creates),
                renews: Arc::clone(&renews),
            },
            SecretString::from("test-api-key".to_owned()),
            true,
            clock,
        );
        let task = tokio::spawn(futures.run());
        tokio::time::sleep(Duration::from_secs(2)).await;
        for _ in 0..50 {
            if creates.load(Ordering::SeqCst) >= 2 {
                break;
            }
            tokio::task::yield_now().await;
        }
        let first_connection = venue.expect_connection();
        assert_eq!(
            FUTURES_STREAM_DEMO.to_owned() + "listen-key",
            first_connection.url
        );
        first_connection.send(Message::text(r#"{"e":"ORDER_TRADE_UPDATE"}"#));
        // Step in 10-second increments so WebSocket heartbeats exchange Ping/Pong instead of
        // jumping 30 minutes in one shot past `dead_after_silence`.
        for _ in 0..181 {
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
        assert!(renews.load(Ordering::SeqCst) >= 1);

        first_connection.break_read();
        tokio::time::sleep(Duration::from_secs(2)).await;
        for _ in 0..100 {
            if creates.load(Ordering::SeqCst) >= 3 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(3, creates.load(Ordering::SeqCst));
        task.abort();
    }
}
