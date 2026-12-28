//! Binance order entry over the shared async WebSocket layer on Hot Core 2.
//!
//! Reuses `layline::websocket::WebSocketConnection` (with `TCP_NODELAY`), encodes requests without
//! heap maps or JSON ASTs, logs strictly after sending, and logs received response frames as
//! temporary scaffold output.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::Result;
use secrecy::SecretString;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::time::sleep;
use tracing::{info, warn};

use super::HEARTBEAT;
use super::endpoint::{
    FUTURES_WS_API_DEMO, FUTURES_WS_API_LIVE, SPOT_WS_API_DEMO, SPOT_WS_API_LIVE,
};
use super::signing::{
    encode_cancel_request, encode_place_request, log_sent_cancel, log_sent_place,
};
use crate::protocol::{ExecutionEvent, OrderCommand, VenueMarketKey};
use layline::backoff::exponential_backoff;
use layline::gnosis::binance::BinanceApiKey;
use layline::time::Clock;
use layline::types::{Exchange, UnderlyingType};
use layline::websocket::{Message, WebSocketClient, WebSocketConnection, WebSocketTarget};

// AI TODO: 我已经看到好几次类似的定义了, 我们真的有必要每一个文件都写一次这两个HardCode的值? 真的不能拥有一个更加统一的定义吗?
const FIRST_RETRY_DELAY: Duration = Duration::from_secs(1);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(60);

pub(super) fn order_entry_url(underlying_type: UnderlyingType, demo: bool) -> &'static str {
    match (underlying_type, demo) {
        (UnderlyingType::Spot, true) => SPOT_WS_API_DEMO,
        (UnderlyingType::Spot, false) => SPOT_WS_API_LIVE,
        (UnderlyingType::Perpetual, true) => FUTURES_WS_API_DEMO,
        (UnderlyingType::Perpetual, false) => FUTURES_WS_API_LIVE,
    }
}

/// Drives one Binance market's (`Spot` or `Perpetual`) order-entry WebSocket session on Core 2.
pub(crate) struct BinanceOrderEntry<WebSocket, TimeSource> {
    connection: WebSocketConnection<WebSocket>,
    api_key: SecretString,
    secret_key: SecretString,
    underlying_type: UnderlyingType,
    demo: bool,
    clock: TimeSource,
    connected_flag: Arc<AtomicBool>,
}

impl<WebSocket, TimeSource> BinanceOrderEntry<WebSocket, TimeSource>
where
    WebSocket: WebSocketClient,
    TimeSource: Clock + Clone + Send + 'static,
{
    pub(crate) fn new(
        client: WebSocket,
        api_key: BinanceApiKey,
        underlying_type: UnderlyingType,
        demo: bool,
        clock: TimeSource,
        connected_flag: Arc<AtomicBool>,
    ) -> Self {
        Self {
            connection: WebSocketConnection::new(client, HEARTBEAT),
            api_key: api_key.api_key(),
            secret_key: api_key.secret_key(),
            underlying_type,
            demo,
            clock,
            connected_flag,
        }
    }

    fn venue_market_key(&self) -> VenueMarketKey {
        VenueMarketKey {
            exchange: Exchange::Binance,
            underlying_type: self.underlying_type,
        }
    }

    pub(crate) async fn connect(&mut self) -> Result<()> {
        let url = order_entry_url(self.underlying_type, self.demo);
        let underlying_type = self.underlying_type;
        info!("connecting Binance {underlying_type:?} order entry to {url}");
        self.connection
            .connect(&WebSocketTarget::new(url), None)
            .await?;
        info!("Binance {underlying_type:?} order entry connected");
        Ok(())
    }

    /// Sends one `OrderCommand` over the active WebSocket: wire frame first, log after flush.
    pub(crate) async fn send_command(&mut self, command: OrderCommand) -> Result<()> {
        let now = self.clock.now();
        match command {
            OrderCommand::Place(place) => {
                let (frame, timestamp_milliseconds) =
                    encode_place_request(&place, &self.api_key, &self.secret_key, now)?;
                self.connection.send_text(frame).await?;
                log_sent_place(&place, timestamp_milliseconds);
            }
            OrderCommand::Cancel(cancel) => {
                let (frame, timestamp_milliseconds) =
                    encode_cancel_request(&cancel, &self.api_key, &self.secret_key, now)?;
                self.connection.send_text(frame).await?;
                log_sent_cancel(&cancel, timestamp_milliseconds);
            }
        }
        Ok(())
    }

    /// Maintains the order-entry session, draining commands while connected and rejecting commands
    /// that arrive while disconnected as `CommandNotSent` so no stale order ever survives a
    /// reconnect delay.
    pub(crate) async fn run(
        mut self,
        mut commands: UnboundedReceiver<OrderCommand>,
        emit_event: impl Fn(ExecutionEvent),
    ) {
        let venue_market_key = self.venue_market_key();
        let mut is_initial = true;
        loop {
            if !self
                // AI TODO: 这里initial attempts的处理非常不好, 从调用方的视角看, 这就是个bool, 那直接传initial不就好了? 干嘛弄的这么麻烦?
                .connect_until_ready(if is_initial { 0 } else { 1 }, &mut commands, &emit_event)
                .await
            {
                return;
            }
            is_initial = false;
            self.connected_flag.store(true, Ordering::Release);
            emit_event(ExecutionEvent::OrderEntryStatusChanged {
                market: venue_market_key,
                ready: true,
            });

            let closed = self.serve_connected(&mut commands, &emit_event).await;
            self.connected_flag.store(false, Ordering::Release);
            emit_event(ExecutionEvent::OrderEntryStatusChanged {
                market: venue_market_key,
                ready: false,
            });
            drain_unsent_commands(&mut commands, &emit_event);
            if closed {
                return;
            }
        }
    }

    /// Returns `true` when connected, or `false` if the command channel closed (worker shutdown).
    async fn connect_until_ready(
        &mut self,
        initial_attempts: u32,
        commands: &mut UnboundedReceiver<OrderCommand>,
        emit_event: &impl Fn(ExecutionEvent),
    ) -> bool {
        let underlying_type = self.underlying_type;
        let mut attempts = initial_attempts;
        if attempts == 0 {
            match self.connect().await {
                Ok(()) => return true,
                Err(error) => {
                    warn!(
                        "initial Binance {underlying_type:?} order entry connect failed: {error:#}"
                    );
                    attempts = 1;
                }
            }
        }
        loop {
            drain_unsent_commands(commands, emit_event);
            let delay = exponential_backoff(attempts, FIRST_RETRY_DELAY, MAX_RETRY_DELAY);
            info!(
                "reconnecting Binance {underlying_type:?} order entry (attempt {attempts}) in {delay:?}"
            );
            tokio::select! {
                () = sleep(delay) => {}
                command_option = commands.recv() => {
                    match command_option {
                        Some(command) => emit_event(ExecutionEvent::CommandNotSent {
                            request_id: command.request_id(),
                        }),
                        None => return false,
                    }
                    continue;
                }
            }
            match self.connect().await {
                Ok(()) => return true,
                Err(error) => {
                    warn!("Binance {underlying_type:?} order entry connect failed: {error:#}");
                    attempts = attempts.saturating_add(1);
                }
            }
        }
    }

    /// Serves commands and inbound messages until disconnect (`false`) or channel shutdown (`true`).
    async fn serve_connected(
        &mut self,
        commands: &mut UnboundedReceiver<OrderCommand>,
        emit_event: &impl Fn(ExecutionEvent),
    ) -> bool {
        let underlying_type = self.underlying_type;
        loop {
            tokio::select! {
                biased;
                command_option = commands.recv() => {
                    let Some(command) = command_option else {
                        return true;
                    };
                    let request_id = command.request_id();
                    match self.send_command(command).await {
                        Ok(()) => {
                            emit_event(ExecutionEvent::CommandSent { request_id });
                        }
                        Err(error) => {
                            // Bytes may have entered the socket before the error, so mark it sent
                            // (indeterminate outcome awaiting reconciliation) rather than NotSent.
                            emit_event(ExecutionEvent::CommandSent { request_id });
                            warn!(
                                "Binance {underlying_type:?} order entry send failed for request {request_id}: {error:#}"
                            );
                            return false;
                        }
                    }
                }
                received_result = self.connection.next_message(&self.clock) => {
                    match received_result {
                        Ok(received) => match received.message {
                            Message::Text(text) => {
                                info!("received Binance {underlying_type:?} order entry message: {text}");
                            }
                            Message::Binary(bytes) => {
                                let byte_count = bytes.len();
                                info!(
                                    "received Binance {underlying_type:?} order entry binary message: {byte_count} bytes"
                                );
                            }
                            _ => {
                                // AI TODO: 这里应该添加unreachable macro, 应为其他类型的消息按理说, 已经被layline中的websocket实现处理过了.
                            }
                        },
                        Err(error) => {
                            warn!("Binance {underlying_type:?} order entry disconnected: {error:#}");
                            return false;
                        }
                    }
                }
            }
        }
    }
}

fn drain_unsent_commands(
    commands: &mut UnboundedReceiver<OrderCommand>,
    emit_event: &impl Fn(ExecutionEvent),
) {
    // AI TODO: 这里用recv many会不会更好? 节省每次调用try recv的开销
    while let Ok(command) = commands.try_recv() {
        emit_event(ExecutionEvent::CommandNotSent {
            request_id: command.request_id(),
        });
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;
    use std::sync::Mutex;

    use rust_decimal::dec;
    use serde_json::{Value, from_str};
    use tokio::sync::mpsc::unbounded_channel;

    use super::*;
    use crate::order::{ClientOrderId, OrderType};
    use crate::protocol::{CancelOrderCommand, ExchangeSymbol, PlaceOrderCommand};
    use layline::testing::MockClock;
    use layline::types::Side;
    use layline::websocket::testing::mock_websocket;

    const NOW_NANOSECONDS: NonZeroU64 =
        NonZeroU64::new(1_792_800_000_000_000_000).expect("not zero");

    fn test_api_key() -> BinanceApiKey {
        from_str(r#"{"api_key":"test-api-key","secret_key":"test-secret-key"}"#)
            .expect("the test key parses")
    }

    fn sample_place(request_number: u64) -> OrderCommand {
        let request_id = NonZeroU64::new(request_number).expect("nonzero");
        OrderCommand::Place(PlaceOrderCommand {
            request_id,
            client_order_id: ClientOrderId::from_nanoseconds(request_id),
            venue_market_key: VenueMarketKey {
                exchange: Exchange::Binance,
                underlying_type: UnderlyingType::Spot,
            },
            exchange_symbol: ExchangeSymbol::new("BTCUSDT").expect("valid"),
            side: Side::Buy,
            order_type: OrderType::Limit,
            price: dec!(100),
            size: dec!(0.1),
            post_only: false,
            reduce_only: false,
        })
    }

    fn sample_cancel(request_number: u64) -> OrderCommand {
        let request_id = NonZeroU64::new(request_number).expect("nonzero");
        OrderCommand::Cancel(CancelOrderCommand {
            request_id,
            client_order_id: ClientOrderId::from_nanoseconds(request_id),
            venue_market_key: VenueMarketKey {
                exchange: Exchange::Binance,
                underlying_type: UnderlyingType::Spot,
            },
            exchange_symbol: ExchangeSymbol::new("BTCUSDT").expect("valid"),
        })
    }

    #[test]
    fn selects_endpoints_by_underlying_and_demo() {
        assert_eq!(
            SPOT_WS_API_DEMO,
            order_entry_url(UnderlyingType::Spot, true)
        );
        assert_eq!(
            SPOT_WS_API_LIVE,
            order_entry_url(UnderlyingType::Spot, false)
        );
        assert_eq!(
            FUTURES_WS_API_DEMO,
            order_entry_url(UnderlyingType::Perpetual, true)
        );
        assert_eq!(
            FUTURES_WS_API_LIVE,
            order_entry_url(UnderlyingType::Perpetual, false)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn order_entry_sends_commands_logs_replies_and_bounces_commands_while_reconnecting() {
        let clock = MockClock::new(NOW_NANOSECONDS);
        let (client, venue) = mock_websocket(clock.clone());
        let connected_flag = Arc::new(AtomicBool::new(false));
        let order_entry = BinanceOrderEntry::new(
            client,
            test_api_key(),
            UnderlyingType::Spot,
            true,
            clock,
            Arc::clone(&connected_flag),
        );
        let (command_sender, command_receiver) = unbounded_channel();
        let events: Arc<Mutex<Vec<ExecutionEvent>>> = Arc::new(Mutex::new(Vec::new()));
        let recorded_events = Arc::clone(&events);

        let task = tokio::spawn(order_entry.run(command_receiver, move |event| {
            recorded_events
                .lock()
                .expect("events mutex not poisoned")
                .push(event);
        }));

        for _ in 0..20 {
            if connected_flag.load(Ordering::Acquire) {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(connected_flag.load(Ordering::Acquire));
        let mut first_connection = venue.expect_connection();

        command_sender
            .send(sample_place(10))
            .expect("receiver is alive");
        command_sender
            .send(sample_cancel(11))
            .expect("receiver is alive");
        first_connection.send(Message::text(r#"{"id":"10","status":200}"#));
        first_connection.send(Message::Binary(vec![1_u8, 2, 3].into()));
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }

        let Message::Text(place_json) = first_connection.expect_received() else {
            panic!("place frame is text");
        };
        let place_val: Value = from_str(place_json.as_str()).expect("valid JSON");
        assert_eq!("order.place", place_val["method"]);
        let Message::Text(cancel_json) = first_connection.expect_received() else {
            panic!("cancel frame is text");
        };
        let cancel_val: Value = from_str(cancel_json.as_str()).expect("valid JSON");
        assert_eq!("order.cancel", cancel_val["method"]);

        // Break the connection; while sleeping in exponential backoff, a newly arrived command
        // must immediately bounce as `CommandNotSent` rather than waiting for reconnect.
        first_connection.break_read();
        for _ in 0..20 {
            if !connected_flag.load(Ordering::Acquire) {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(!connected_flag.load(Ordering::Acquire));

        command_sender
            .send(sample_place(12))
            .expect("receiver is alive");
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }

        // Advance past backoff so reconnect completes, then drop sender for clean shutdown.
        tokio::time::sleep(Duration::from_secs(2)).await;
        for _ in 0..20 {
            if connected_flag.load(Ordering::Acquire) {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(connected_flag.load(Ordering::Acquire));
        let _second_connection = venue.expect_connection();

        drop(command_sender);
        task.await
            .expect("order entry exits cleanly on channel close");

        let captured = events.lock().expect("events mutex not poisoned");
        assert!(captured.contains(&ExecutionEvent::CommandSent {
            request_id: NonZeroU64::new(10).expect("nonzero"),
        }));
        assert!(captured.contains(&ExecutionEvent::CommandSent {
            request_id: NonZeroU64::new(11).expect("nonzero"),
        }));
        assert!(captured.contains(&ExecutionEvent::CommandNotSent {
            request_id: NonZeroU64::new(12).expect("nonzero"),
        }));
    }
}
