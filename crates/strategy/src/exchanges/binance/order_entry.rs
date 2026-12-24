//! Binance order entry over the synchronous WebSocket API.
//!
//! The background runtime builds a blocking connection and hands it to the strategy main thread.
//! From then on the main thread owns the socket; this file only encodes requests, records the
//! response frames and keeps the connection alive. Response contents are not interpreted yet.

use std::collections::BTreeMap;
use std::io::ErrorKind;
use std::net::{SocketAddr, TcpStream};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use secrecy::SecretString;
use tokio::net::lookup_host;
use tokio::task::spawn_blocking;
use tokio::time::timeout;
use tracing::{info, warn};
use tungstenite::stream::MaybeTlsStream;
use tungstenite::{Error as TungsteniteError, Message, WebSocket};

use super::HEARTBEAT;
use super::endpoint::{
    FUTURES_WS_API_DEMO, FUTURES_WS_API_LIVE, SPOT_WS_API_DEMO, SPOT_WS_API_LIVE,
};
use super::signing::signed_request;
use crate::order::{ClientOrderId, Order, OrderType, RequestId};
use crate::order_entry::{OrderEntryConnection, OrderEntryKey};
use layline::gnosis::binance::BinanceApiKey;
use layline::gnosis::client::GnosisClient;
use layline::time::get_current_timestamp_nanoseconds;
use layline::types::{Side, UnderlyingType};

const RESPONSE_POLL_INTERVAL: Duration = Duration::from_millis(10);

/// Builds a Binance order entry session in the background. The blocking connect runs on a blocking
/// worker so the strategy main thread never waits for DNS, TLS or the WebSocket handshake.
pub(crate) async fn build_connection(
    key: OrderEntryKey,
    demo: bool,
    gnosis_client: GnosisClient,
) -> Result<Box<dyn OrderEntryConnection>> {
    let api_key: BinanceApiKey = gnosis_client
        .fetch(demo)
        .await
        .context("failed to fetch the Binance trading gnosis for order entry")?;
    let url = match (key.underlying_type, demo) {
        (UnderlyingType::Spot, true) => SPOT_WS_API_DEMO,
        (UnderlyingType::Spot, false) => SPOT_WS_API_LIVE,
        (UnderlyingType::Perpetual, true) => FUTURES_WS_API_DEMO,
        (UnderlyingType::Perpetual, false) => FUTURES_WS_API_LIVE,
    };
    let underlying_type = key.underlying_type;
    info!("connecting Binance order entry to {url} for {underlying_type:?}");
    let parsed_url = url::Url::parse(url).context("invalid Binance order entry URL")?;
    let host = parsed_url
        .host_str()
        .context("Binance order entry URL has no host")?
        .to_owned();
    let port = parsed_url
        .port_or_known_default()
        .context("Binance order entry URL has no port")?;
    let addresses = timeout(HEARTBEAT.connect_timeout, lookup_host((host, port)))
        .await
        .context("Binance order entry DNS lookup timed out")?
        .context("failed to resolve Binance order entry host")?
        .collect::<Vec<_>>();

    // The synchronous tungstenite handshake blocks; it must not run on a tokio worker thread.
    let websocket =
        spawn_blocking(move || connect_blocking(url, &addresses, HEARTBEAT.connect_timeout))
            .await
            .context("Binance order entry connect task failed")??;
    info!(
        "Binance order entry connected for {:?}",
        key.underlying_type
    );

    let secret_key = api_key.secret_key();
    let api_key = api_key.api_key();
    Ok(Box::new(BinanceOrderEntryConnection {
        websocket,
        api_key,
        secret_key,
        underlying_type: key.underlying_type,
        last_received: Instant::now(),
        last_ping_sent: Instant::now(),
        next_poll_at: Instant::now(),
        pending_responses: 0,
    }))
}

fn connect_blocking(
    url: &'static str,
    addresses: &[SocketAddr],
    timeout: Duration,
) -> Result<WebSocket<MaybeTlsStream<TcpStream>>> {
    let mut last_error_option: Option<anyhow::Error> = None;
    for address in addresses {
        let stream = match TcpStream::connect_timeout(address, timeout) {
            Ok(stream) => stream,
            Err(error) => {
                last_error_option = Some(error.into());
                continue;
            }
        };
        stream.set_read_timeout(Some(timeout))?;
        stream.set_write_timeout(Some(timeout))?;
        let (mut websocket, response) = match tungstenite::client_tls(url, stream) {
            Ok(connected) => connected,
            Err(error) => {
                last_error_option = Some(anyhow!("WebSocket handshake failed: {error}"));
                continue;
            }
        };
        let status = response.status();
        info!("Binance order entry WebSocket handshake returned {status}");
        configure_socket(&mut websocket)?;
        return Ok(websocket);
    }
    Err(last_error_option.unwrap_or_else(|| anyhow!("Binance order entry resolved no addresses")))
}

fn configure_socket(websocket: &mut WebSocket<MaybeTlsStream<TcpStream>>) -> Result<()> {
    match websocket.get_mut() {
        MaybeTlsStream::Plain(stream) => configure_tcp_stream(stream),
        MaybeTlsStream::Rustls(stream) => configure_tcp_stream(&mut stream.sock),
        _ => bail!("unsupported Binance order entry WebSocket stream"),
    }
}

fn configure_tcp_stream(stream: &mut TcpStream) -> Result<()> {
    stream.set_read_timeout(None)?;
    stream.set_write_timeout(None)?;
    stream.set_nonblocking(true)?;
    Ok(())
}

struct BinanceOrderEntryConnection {
    websocket: WebSocket<MaybeTlsStream<TcpStream>>,
    api_key: SecretString,
    secret_key: SecretString,
    underlying_type: UnderlyingType,
    last_received: Instant,
    last_ping_sent: Instant,
    next_poll_at: Instant,
    pending_responses: u32,
}

impl BinanceOrderEntryConnection {
    /// Sends one order request and counts the response it will produce.
    fn send_request(&mut self, method: &str, request_id: u64, request: String) -> Result<()> {
        self.write_message(Message::text(request))?;
        self.pending_responses = self.pending_responses.saturating_add(1);
        self.next_poll_at = Instant::now();
        let underlying_type = self.underlying_type;
        info!("sent Binance {underlying_type:?} {method} request id={request_id}");
        Ok(())
    }

    /// Queues one WebSocket message and flushes what the socket accepts now.
    ///
    /// `WouldBlock` is not a send failure: the socket is non-blocking, so it may accept only part
    /// of the bytes or none at all for the moment. Tungstenite keeps the unsent frame in its write
    /// buffer, and the next poll flushes it again. Treating this as an error
    /// would drop or duplicate a request that may already be partially written.
    fn write_message(&mut self, message: Message) -> Result<()> {
        match self.websocket.write(message) {
            Ok(()) => {}
            Err(error) if is_would_block(&error) => {
                warn!(
                    "Binance order entry write would block; leaving the frame buffered for the next poll"
                );
            }
            Err(error) => return Err(error.into()),
        }
        match self.websocket.flush() {
            Ok(()) => {}
            Err(error) if is_would_block(&error) => {
                warn!(
                    "Binance order entry flush would block; leaving the write buffer for the next poll"
                );
            }
            Err(error) => return Err(error.into()),
        }
        Ok(())
    }

    /// Flushes pending frames without blocking; `WouldBlock` leaves them buffered for the next
    /// poll.
    fn flush(&mut self) -> Result<()> {
        match self.websocket.flush() {
            Ok(()) => Ok(()),
            Err(error) if is_would_block(&error) => {
                warn!(
                    "Binance order entry flush would block; leaving the write buffer for the next poll"
                );
                Ok(())
            }
            Err(error) => Err(error.into()),
        }
    }

    fn check_heartbeat(&mut self, now: Instant) -> Result<()> {
        let silence = now.saturating_duration_since(self.last_received);
        if silence >= HEARTBEAT.dead_after_silence {
            bail!("Binance order entry connection has been silent for {silence:?}");
        }
        let since_ping = now.saturating_duration_since(self.last_ping_sent);
        if silence >= HEARTBEAT.ping_after_idle && since_ping >= HEARTBEAT.ping_after_idle {
            self.write_message(Message::Ping(Default::default()))?;
            self.last_ping_sent = now;
            info!("sent a Binance order entry heartbeat ping");
        }
        Ok(())
    }

    fn place_params(&self, order: &Order, exchange_symbol: &str) -> BTreeMap<&'static str, String> {
        let mut params = BTreeMap::new();
        params.insert("symbol", exchange_symbol.to_owned());
        params.insert(
            "side",
            match order.side {
                Side::Buy => "BUY",
                Side::Sell => "SELL",
            }
            .to_owned(),
        );
        params.insert(
            "type",
            match order.order_type {
                OrderType::Limit => "LIMIT",
                OrderType::Market => "MARKET",
            }
            .to_owned(),
        );
        params.insert("quantity", order.size.to_string());
        params.insert("newClientOrderId", order.client_order_id.clone());
        if order.order_type == OrderType::Limit {
            params.insert(
                "timeInForce",
                if order.post_only { "GTX" } else { "GTC" }.to_owned(),
            );
            params.insert("price", order.price.to_string());
        }
        if order.reduce_only && self.underlying_type == UnderlyingType::Perpetual {
            params.insert("reduceOnly", "true".to_owned());
        }
        params
    }
}

impl OrderEntryConnection for BinanceOrderEntryConnection {
    fn send_place(
        &mut self,
        order: &Order,
        exchange_symbol: &str,
        request_id: RequestId,
    ) -> Result<()> {
        let now = get_current_timestamp_nanoseconds();
        let params = self.place_params(order, exchange_symbol);
        let request = signed_request(
            "order.place",
            request_id.get(),
            params,
            &self.api_key,
            &self.secret_key,
            now,
        )?;
        let underlying_type = self.underlying_type;
        let side = order.side;
        let order_type = order.order_type;
        let price = order.price;
        let size = order.size;
        let client_order_id = &order.client_order_id;
        info!(
            "placing Binance {underlying_type:?} order client_order_id={client_order_id} symbol={exchange_symbol} side={side:?} type={order_type:?} price={price} size={size}"
        );
        self.send_request("order.place", request_id.get(), request)
    }

    fn send_cancel(
        &mut self,
        client_order_id: &ClientOrderId,
        exchange_symbol: &str,
        request_id: RequestId,
    ) -> Result<()> {
        let now = get_current_timestamp_nanoseconds();
        let mut params = BTreeMap::new();
        params.insert("symbol", exchange_symbol.to_owned());
        params.insert("origClientOrderId", client_order_id.to_owned());
        let request = signed_request(
            "order.cancel",
            request_id.get(),
            params,
            &self.api_key,
            &self.secret_key,
            now,
        )?;
        let underlying_type = self.underlying_type;
        info!(
            "canceling Binance {underlying_type:?} order client_order_id={client_order_id} symbol={exchange_symbol}"
        );
        self.send_request("order.cancel", request_id.get(), request)
    }

    fn poll(&mut self, now: Instant) -> Result<()> {
        self.flush()?;
        loop {
            match self.websocket.read() {
                Ok(message) => {
                    self.last_received = now;
                    match message {
                        Message::Text(text) => {
                            self.pending_responses = self.pending_responses.saturating_sub(1);
                            info!("received Binance order entry message: {text}");
                        }
                        Message::Binary(bytes) => {
                            self.pending_responses = self.pending_responses.saturating_sub(1);
                            info!(
                                "received Binance order entry binary message: {} bytes",
                                bytes.len()
                            );
                        }
                        Message::Close(frame) => {
                            let _ = self.flush();
                            bail!("Binance order entry connection closed: {frame:?}");
                        }
                        Message::Ping(_) | Message::Pong(_) | Message::Frame(_) => {}
                    }
                    self.flush()?;
                }
                Err(error) if is_would_block(&error) => break,
                Err(TungsteniteError::ConnectionClosed | TungsteniteError::AlreadyClosed) => {
                    bail!("Binance order entry connection closed");
                }
                Err(error) => return Err(error.into()),
            }
        }
        self.check_heartbeat(now)?;
        self.next_poll_at = if self.pending_responses > 0 {
            now + RESPONSE_POLL_INTERVAL
        } else {
            let next_ping = (self.last_received + HEARTBEAT.ping_after_idle)
                .max(self.last_ping_sent + HEARTBEAT.ping_after_idle);
            let dead = self.last_received + HEARTBEAT.dead_after_silence;
            next_ping.min(dead)
        };
        Ok(())
    }

    fn next_poll_time(&self) -> Instant {
        self.next_poll_at
    }
}

fn is_would_block(error: &TungsteniteError) -> bool {
    matches!(error, TungsteniteError::Io(error) if error.kind() == ErrorKind::WouldBlock)
}
