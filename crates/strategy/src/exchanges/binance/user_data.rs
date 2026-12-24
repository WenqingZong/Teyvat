//! Binance private user data streams: spot through the WebSocket API and USDⓈ-M futures through
//! a listenKey. Subscription is implemented; the received events are not parsed yet.

use std::time::Duration;

use anyhow::{Context, Error, Result, bail};
use secrecy::{ExposeSecret, SecretString};
use serde_json::Value;
use tokio::time::{MissedTickBehavior, interval, sleep, timeout};
use tracing::{info, warn};

use super::listen_key::ListenKeySource;
use super::signing::{SPOT_SUBSCRIBE_REQUEST_ID, spot_subscribe_request};
use layline::backoff::exponential_backoff;
use layline::gnosis::binance::BinanceApiKey;
use layline::http::REQUEST_TIMEOUT;
use layline::time::Clock;
use layline::websocket::{
    Heartbeat, Message, WebSocketClient, WebSocketConnection, WebSocketTarget,
};

// AI TODO: 和之前一样的要求, 使用ConnectedApi struct, 这样我们连接的每一个端点, 都有url, 有description, 有doc link, 方便日后审阅. 以及记得为策略本身添加http server,
const SPOT_WS_API_LIVE: &str = "wss://ws-api.binance.com:443/ws-api/v3";
const SPOT_WS_API_DEMO: &str = "wss://demo-ws-api.binance.com/ws-api/v3";
const FUTURES_STREAM_LIVE: &str = "wss://fstream.binance.com/private/ws/";
const FUTURES_STREAM_DEMO: &str = "wss://demo-fstream.binance.com/private/ws/";
const FIRST_RETRY_DELAY: Duration = Duration::from_secs(1);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(60);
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

// AI TODO: 这个struct应该命名成SpotUserDataStream, 才会具有可读性一些.
pub(super) struct SpotUserData<WebSocket, TimeSource> {
    connection: WebSocketConnection<WebSocket>,
    api_key: BinanceApiKey,
    demo: bool,
    clock: TimeSource,
}

impl<WebSocket, TimeSource> SpotUserData<WebSocket, TimeSource>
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
        let target = WebSocketTarget::new(spot_ws_api_url(self.demo));
        self.connection.connect(&target, None).await?;
        let request = spot_subscribe_request(
            &self.api_key.api_key(),
            &self.api_key.secret_key(),
            self.clock.now(),
        )?;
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
                Ok(_) => {}
                Err(error) => return error,
            }
        }
    }

    pub(super) async fn run(mut self) {
        loop {
            let error = self.read_until_lost().await;
            warn!("Binance spot user data stream lost: {error:#}");
            self.reconnect().await;
        }
    }

    async fn reconnect(&mut self) {
        let mut attempts = 0u32;
        loop {
            attempts = attempts.saturating_add(1);
            let delay = exponential_backoff(attempts, FIRST_RETRY_DELAY, MAX_RETRY_DELAY);
            sleep(delay).await;
            match self.connect().await {
                Ok(()) => {
                    info!("Binance spot user data stream reconnected");
                    return;
                }
                Err(error) => warn!("Binance spot user data stream reconnect failed: {error:#}"),
            }
        }
    }
}

pub(super) struct FuturesUserData<WebSocket, ListenKeys, TimeSource> {
    connection: WebSocketConnection<WebSocket>,
    api_key: SecretString,
    listen_keys: ListenKeys,
    demo: bool,
    clock: TimeSource,
}

impl<WebSocket, ListenKeys, TimeSource> FuturesUserData<WebSocket, ListenKeys, TimeSource>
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
        self.connection.connect(&target, None).await?;
        info!("Binance futures user data stream connected");
        Ok(())
    }

    async fn renew(&self) -> Result<()> {
        self.listen_keys.renew(&self.api_key).await
    }

    async fn read_or_renew(&mut self, renewal: &mut tokio::time::Interval) -> Result<()> {
        loop {
            let message_result = tokio::select! {
                message_result = self.connection.next_message(&self.clock) => Some(message_result),
                _ = renewal.tick() => None,
            };
            match message_result {
                Some(Ok(_)) => {}
                Some(Err(error)) => return Err(error),
                None => {
                    self.renew().await?;
                }
            }
        }
    }

    async fn reconnect(&mut self) {
        let mut attempts = 0u32;
        loop {
            attempts = attempts.saturating_add(1);
            let delay = exponential_backoff(attempts, FIRST_RETRY_DELAY, MAX_RETRY_DELAY);
            sleep(delay).await;
            match self.connect().await {
                Ok(()) => {
                    info!("Binance futures user data stream reconnected");
                    return;
                }
                Err(error) => warn!("Binance futures user data stream reconnect failed: {error:#}"),
            }
        }
    }

    pub(super) async fn run(mut self) {
        loop {
            let mut renewal = interval(LISTEN_KEY_RENEWAL_INTERVAL);
            renewal.set_missed_tick_behavior(MissedTickBehavior::Delay);
            renewal.tick().await;
            if let Err(error) = self.read_or_renew(&mut renewal).await {
                warn!("Binance futures user data stream lost: {error:#}");
            }
            self.reconnect().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;
    use std::sync::Arc;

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

    #[tokio::test]
    async fn spot_user_data_subscribes() {
        let clock = MockClock::new(NOW_NANOSECONDS);
        let (client, venue) = mock_websocket(clock.clone());
        venue.respond_with(Arc::new(|message| {
            let Message::Text(text) = message else {
                return None;
            };
            let request: Value = from_str(text.as_str()).ok()?;
            if request.get("method").and_then(Value::as_str)
                != Some("userDataStream.subscribe.signature")
            {
                return None;
            }
            Some(Message::text(
                r#"{"id":"1","status":200,"result":{"subscriptionId":0}}"#,
            ))
        }));
        let mut spot =
            SpotUserData::new(client, super::super::HEARTBEAT, test_api_key(), true, clock);
        spot.connect().await.expect("the subscription succeeds");

        let mut connection = venue.expect_connection();
        let Message::Text(text) = connection.expect_received() else {
            panic!("the subscription request is text");
        };
        let request: Value = from_str(text.as_str()).expect("the request is JSON");
        assert_eq!(
            Some("userDataStream.subscribe.signature"),
            request.get("method").and_then(Value::as_str)
        );
        assert_eq!(
            Some("test-api-key"),
            request.pointer("/params/apiKey").and_then(Value::as_str)
        );
        let timestamp = request
            .pointer("/params/timestamp")
            .and_then(Value::as_u64)
            .expect("the request carries a timestamp");
        assert_eq!(NOW_NANOSECONDS.get() / 1_000_000, timestamp);
    }

    struct MockListenKeySource;

    impl ListenKeySource for MockListenKeySource {
        async fn create(&self, _api_key: &SecretString) -> Result<SecretString> {
            Ok(SecretString::from("listen-key".to_owned()))
        }

        async fn renew(&self, _api_key: &SecretString) -> Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn futures_user_data_connects_with_listen_key() {
        let clock = MockClock::new(NOW_NANOSECONDS);
        let (client, venue) = mock_websocket(clock.clone());
        let mut futures = FuturesUserData::new(
            client,
            super::super::HEARTBEAT,
            MockListenKeySource,
            SecretString::from("test-api-key".to_owned()),
            true,
            clock,
        );
        futures.connect().await.expect("the stream connects");

        let connection = venue.expect_connection();
        assert_eq!(
            FUTURES_STREAM_DEMO.to_owned() + "listen-key",
            connection.url
        );
    }
}
