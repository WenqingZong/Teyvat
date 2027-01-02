//! Hot Core 2 (`ExecutionWorker`) and venue-specific execution adapters.
//!
//! Hot Core 2 runs a dedicated `current_thread` Tokio runtime. When pinned via `[affinity]
//! execution = <cpu>`, it busy-polls (`event_interval = 1` + non-parking poller task) so commands
//! pushed by Hot Core 1 into the lock-free SPSC ring are drained within hundreds of nanoseconds
//! without kernel wakeup latency. When unpinned (VPS or unit tests), it parks cleanly on `Notify`
//! when idle.

pub(crate) mod binance;
mod okx;

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle as ThreadJoinHandle};

use anyhow::{Context, Result};
use tokio::runtime::{Builder as RuntimeBuilder, Handle};
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use tokio::sync::{Notify, watch};
use tokio::task::{JoinHandle, yield_now};
use tracing::{info, warn};

use crate::order_rate_limit::OrderRateLimiters;
use crate::protocol::{ExecutionEvent, OrderCommand, VenueMarketKey};
use crate::spsc::{SpscReceiver, SpscSender};
use binance::BinanceKeyProvider;
use leyline::affinity::{CoreId, pin_current_thread};
use leyline::provider_api::ConnectedApis;
use leyline::types::{Exchange, SpeedMode};

const EXECUTION_THREAD_NAME: &str = "execution";
const BUSY_POLL_EVENT_INTERVAL: u32 = 1;
const COMMAND_DRAIN_BATCH_LIMIT: usize = 64;

/// Handle held by Hot Core 1 / framework bootstrap to stop and join Hot Core 2 cleanly on exit.
pub(crate) struct ExecutionWorkerHandle {
    shutdown_sender: watch::Sender<bool>,
    command_wakeup_option: Option<Arc<Notify>>,
    thread_option: Option<ThreadJoinHandle<()>>,
}

impl ExecutionWorkerHandle {
    pub(crate) fn shutdown_and_join(&mut self) {
        let _ = self.shutdown_sender.send(true);
        if let Some(notify) = &self.command_wakeup_option {
            notify.notify_one();
        }
        if let Some(thread) = self.thread_option.take()
            && thread.join().is_err()
        {
            warn!("the execution worker thread panicked while shutting down");
        }
    }
}

impl Drop for ExecutionWorkerHandle {
    fn drop(&mut self) {
        self.shutdown_and_join();
    }
}

struct MarketRoute {
    connected: Arc<AtomicBool>,
    sender: UnboundedSender<OrderCommand>,
}

/// Routes commands popped from Core 1's SPSC queue to the matching market's order-entry session,
/// or bounces them immediately as `CommandNotSent` when that session is offline or unimplemented.
pub(crate) struct CommandRouter {
    routes: HashMap<VenueMarketKey, MarketRoute>,
}

impl CommandRouter {
    pub(crate) fn new() -> Self {
        Self {
            routes: HashMap::new(),
        }
    }

    pub(crate) fn insert(
        &mut self,
        venue_market_key: VenueMarketKey,
        connected: Arc<AtomicBool>,
        sender: UnboundedSender<OrderCommand>,
    ) {
        self.routes
            .insert(venue_market_key, MarketRoute { connected, sender });
    }

    pub(crate) fn dispatch(&self, command: OrderCommand, emit_event: &impl Fn(ExecutionEvent)) {
        let venue_market_key = command.venue_market_key();
        let request_id = command.request_id();
        let Some(route) = self.routes.get(&venue_market_key) else {
            emit_event(ExecutionEvent::CommandNotSent { request_id });
            return;
        };
        if !route.connected.load(Ordering::Acquire) || route.sender.send(command).is_err() {
            emit_event(ExecutionEvent::CommandNotSent { request_id });
        }
    }
}

/// Configuration and channels handed to Core 2 (`execution` thread) on startup.
pub(crate) struct ExecutionWorkerInit<Keys> {
    pub venue_market_keys: HashSet<VenueMarketKey>,
    pub demo: bool,
    pub speed_mode: SpeedMode,
    pub execution_cpu_option: Option<CoreId>,
    pub housekeeping_runtime: Handle,
    pub key_provider: Keys,
    pub command_receiver: SpscReceiver<OrderCommand>,
    pub event_sender: SpscSender<ExecutionEvent>,
}

/// Spawns Core 2 (`execution` thread) for the strategy's configured `(Exchange, UnderlyingType)`
/// market slices.
pub(crate) fn spawn_execution_worker<Keys: BinanceKeyProvider>(
    init: ExecutionWorkerInit<Keys>,
) -> Result<ExecutionWorkerHandle> {
    let busy_poll = init.speed_mode == SpeedMode::HighSpeed;
    assert_eq!(
        busy_poll,
        init.execution_cpu_option.is_some(),
        "high_speed execution requires a pinned CPU and low_speed execution forbids one"
    );
    let mut runtime_builder = RuntimeBuilder::new_current_thread();
    runtime_builder.enable_all();
    if busy_poll {
        runtime_builder.event_interval(BUSY_POLL_EVENT_INTERVAL);
    }
    let runtime = runtime_builder
        .build()
        .context("failed to build the execution worker runtime")?;
    let (shutdown_sender, shutdown_receiver) = watch::channel(false);
    let command_wakeup_option = init.command_receiver.wakeup_notify();
    let execution_cpu_option = init.execution_cpu_option;
    let demo = init.demo;
    let speed_mode = init.speed_mode;

    let thread = thread::Builder::new()
        .name(EXECUTION_THREAD_NAME.to_owned())
        .spawn(move || {
            if let Some(cpu_id) = execution_cpu_option {
                pin_current_thread(cpu_id).expect("the affinity config was validated at startup");
            }
            info!("execution worker started (speed_mode={speed_mode}, demo={demo})");
            runtime.block_on(run_execution_worker(init, shutdown_receiver));
            info!("execution worker stopped");
        })
        .context("failed to spawn the execution worker thread")?;

    Ok(ExecutionWorkerHandle {
        shutdown_sender,
        command_wakeup_option,
        thread_option: Some(thread),
    })
}

async fn run_execution_worker<Keys: BinanceKeyProvider>(
    init: ExecutionWorkerInit<Keys>,
    mut shutdown_receiver: watch::Receiver<bool>,
) {
    let ExecutionWorkerInit {
        venue_market_keys,
        demo,
        speed_mode: _,
        execution_cpu_option: _,
        housekeeping_runtime,
        key_provider,
        command_receiver,
        event_sender,
    } = init;
    let event_sender = Arc::new(Mutex::new(event_sender));
    let make_emitter = |sender: &Arc<Mutex<SpscSender<ExecutionEvent>>>| {
        let sender = Arc::clone(sender);
        move |event: ExecutionEvent| {
            let mut guard = sender
                .lock()
                .expect("Core 2 event sender lock is uncontended on current_thread runtime");
            if guard.try_send(event).is_err() {
                warn!("execution event ring to Hot Core 1 is full; event dropped");
            }
        }
    };

    let mut binance_underlyings = HashSet::new();
    let mut okx_underlyings = HashSet::new();
    for venue_market_key in &venue_market_keys {
        match venue_market_key.exchange {
            Exchange::Binance => {
                binance_underlyings.insert(venue_market_key.underlying_type);
            }
            Exchange::Okx => {
                okx_underlyings.insert(venue_market_key.underlying_type);
            }
        }
    }

    let mut router = CommandRouter::new();
    let mut tasks: Vec<JoinHandle<()>> = Vec::new();

    if !binance_underlyings.is_empty() {
        let key_future = binance::fetch_binance_key_with_retry(&key_provider, demo);
        let api_key_option = tokio::select! {
            key = key_future => Some(key),
            _ = wait_for_shutdown(&mut shutdown_receiver) => None,
        };
        let Some(api_key) = api_key_option else {
            return;
        };
        tasks.extend(binance::spawn_user_data_streams(
            &binance_underlyings,
            demo,
            &api_key,
            &housekeeping_runtime,
        ));
        for underlying_type in &binance_underlyings {
            let venue_market_key = VenueMarketKey {
                exchange: Exchange::Binance,
                underlying_type: *underlying_type,
            };
            let connected = Arc::new(AtomicBool::new(false));
            let (market_sender, market_receiver) = unbounded_channel();
            router.insert(venue_market_key, Arc::clone(&connected), market_sender);
            tasks.push(binance::spawn_order_entry(
                *underlying_type,
                demo,
                api_key.clone(),
                housekeeping_runtime.clone(),
                connected,
                market_receiver,
                make_emitter(&event_sender),
            ));
        }
    }

    for underlying_type in okx_underlyings {
        tasks.push(tokio::spawn(okx::run_dummy_stream(underlying_type, demo)));
    }

    let emitter = make_emitter(&event_sender);
    drive_command_ring(command_receiver, &router, &emitter, &mut shutdown_receiver).await;

    drop(router);
    for task in tasks {
        task.abort();
    }
}

/// Drains Core 1's SPSC command ring: busy-yielding when pinned (`busy_poll = true`) so the
/// runtime never parks, or sleeping on `Notify` when unpinned and idle.
pub(crate) async fn drive_command_ring(
    mut command_receiver: SpscReceiver<OrderCommand>,
    router: &CommandRouter,
    emit_event: &impl Fn(ExecutionEvent),
    shutdown_receiver: &mut watch::Receiver<bool>,
) {
    let wakeup_option = command_receiver.wakeup_notify();
    loop {
        if *shutdown_receiver.borrow() {
            return;
        }
        let mut drained = 0usize;
        while drained < COMMAND_DRAIN_BATCH_LIMIT {
            let Some(command) = command_receiver.try_recv() else {
                break;
            };
            router.dispatch(command, emit_event);
            drained += 1;
        }

        if drained > 0 {
            yield_now().await;
            continue;
        }

        let Some(notify) = &wakeup_option else {
            yield_now().await;
            continue;
        };
        let notified = notify.notified();
        if !command_receiver.prepare_park() {
            continue;
        }
        tokio::select! {
            () = notified => {}
            () = wait_for_shutdown(shutdown_receiver) => return,
        }
    }
}

async fn wait_for_shutdown(shutdown_receiver: &mut watch::Receiver<bool>) {
    while !*shutdown_receiver.borrow_and_update() {
        if shutdown_receiver.changed().await.is_err() {
            return;
        }
    }
}

/// The venue APIs contacted by a trading strategy whose topics span `exchanges`.
pub(crate) fn connected_apis_for(exchanges: &HashSet<Exchange>) -> ConnectedApis {
    let mut apis = ConnectedApis::new();
    for exchange in exchanges {
        match exchange {
            Exchange::Binance => {
                apis.insert(Exchange::Binance, binance::CONNECTED_APIS);
            }
            Exchange::Okx => {
                apis.insert(Exchange::Okx, okx::CONNECTED_APIS);
            }
        }
    }
    apis
}

/// Builds the Core 1 order rate limiters for every implemented execution market in `markets`.
pub(crate) fn order_rate_limiters(markets: &HashSet<VenueMarketKey>) -> OrderRateLimiters {
    let mut by_market = HashMap::new();
    for market in markets {
        match market.exchange {
            Exchange::Binance => {
                by_market.insert(*market, binance::order_rate_limiter(market.underlying_type));
            }
            Exchange::Okx => {}
        }
    }
    OrderRateLimiters::new(by_market)
}

#[cfg(test)]
mod tests {
    use std::future::pending;
    use std::num::NonZeroU64;
    use std::time::Duration;

    use rust_decimal::dec;
    use tokio::time::timeout;

    use super::*;
    use crate::order::{ClientOrderId, OrderType};
    use crate::protocol::{ExchangeSymbol, PlaceOrderCommand};
    use crate::spsc::{spsc_channel, spsc_channel_with_wakeup};
    use leyline::types::{Side, UnderlyingType};

    fn sample_command(exchange: Exchange, request_number: u64) -> OrderCommand {
        let request_id = NonZeroU64::new(request_number).expect("nonzero");
        OrderCommand::Place(PlaceOrderCommand {
            request_id,
            client_order_id: ClientOrderId::from_nanoseconds(request_id),
            venue_market_key: VenueMarketKey {
                exchange,
                underlying_type: UnderlyingType::Spot,
            },
            exchange_symbol: ExchangeSymbol::new("BTCUSDT").expect("valid"),
            side: Side::Buy,
            order_type: OrderType::Limit,
            price: dec!(100),
            size: dec!(1),
            post_only: false,
            reduce_only: false,
        })
    }

    #[test]
    fn router_dispatches_to_connected_route_and_bounces_offline_or_unmapped_markets() {
        let binance_spot = VenueMarketKey {
            exchange: Exchange::Binance,
            underlying_type: UnderlyingType::Spot,
        };
        let connected = Arc::new(AtomicBool::new(false));
        let (route_sender, mut route_receiver) = unbounded_channel();
        let mut router = CommandRouter::new();
        router.insert(binance_spot, Arc::clone(&connected), route_sender);

        let events = Mutex::new(Vec::new());
        let record = |event| events.lock().expect("lock").push(event);

        // Offline route bounces immediately.
        router.dispatch(sample_command(Exchange::Binance, 1), &record);
        // Unmapped exchange (OKX) bounces immediately.
        router.dispatch(sample_command(Exchange::Okx, 2), &record);

        connected.store(true, Ordering::Release);
        router.dispatch(sample_command(Exchange::Binance, 3), &record);
        assert_eq!(
            NonZeroU64::new(3).expect("nonzero"),
            route_receiver
                .try_recv()
                .expect("connected route receives command")
                .request_id()
        );

        let captured = events.into_inner().expect("lock");
        assert_eq!(
            vec![
                ExecutionEvent::CommandNotSent {
                    request_id: NonZeroU64::new(1).expect("nonzero"),
                },
                ExecutionEvent::CommandNotSent {
                    request_id: NonZeroU64::new(2).expect("nonzero"),
                },
            ],
            captured
        );
    }

    #[tokio::test]
    async fn unpinned_execution_worker_spawns_processes_commands_and_shuts_down_cleanly() {
        use leyline::gnosis::binance::BinanceApiKey;

        struct UnusedKeyProvider;
        impl BinanceKeyProvider for UnusedKeyProvider {
            async fn fetch_binance_key(&self, _demo: bool) -> Result<BinanceApiKey> {
                anyhow::bail!("OKX test does not fetch Binance keys")
            }
        }

        let (mut command_sender, command_receiver) = spsc_channel_with_wakeup(8);
        let (event_sender, mut event_receiver) = spsc_channel(8);
        let venue_market_keys = HashSet::from([VenueMarketKey {
            exchange: Exchange::Okx,
            underlying_type: UnderlyingType::Perpetual,
        }]);

        let mut handle = spawn_execution_worker(ExecutionWorkerInit {
            venue_market_keys,
            demo: true,
            speed_mode: SpeedMode::LowSpeed,
            execution_cpu_option: None,
            housekeeping_runtime: Handle::current(),
            key_provider: UnusedKeyProvider,
            command_receiver,
            event_sender,
        })
        .expect("execution worker spawns");

        command_sender
            .try_send(sample_command(Exchange::Okx, 77))
            .expect("command enqueues");

        let bounced = timeout(Duration::from_secs(2), async {
            loop {
                if let Some(event) = event_receiver.try_recv() {
                    return event;
                }
                yield_now().await;
            }
        })
        .await
        .expect("worker answers command via event ring");

        assert_eq!(
            ExecutionEvent::CommandNotSent {
                request_id: NonZeroU64::new(77).expect("nonzero"),
            },
            bounced
        );

        handle.shutdown_and_join();
    }

    #[test]
    fn connected_apis_include_only_requested_exchanges() {
        let binance_only = connected_apis_for(&HashSet::from([Exchange::Binance]));
        assert!(binance_only.contains_key(&Exchange::Binance));
        assert!(!binance_only.contains_key(&Exchange::Okx));

        let both = connected_apis_for(&HashSet::from([Exchange::Binance, Exchange::Okx]));
        assert_eq!(2, both.len());
    }

    #[test]
    fn order_rate_limiters_populate_binance_markets_and_skip_okx() {
        let spot = VenueMarketKey {
            exchange: Exchange::Binance,
            underlying_type: UnderlyingType::Spot,
        };
        let perpetual = VenueMarketKey {
            exchange: Exchange::Binance,
            underlying_type: UnderlyingType::Perpetual,
        };
        let okx = VenueMarketKey {
            exchange: Exchange::Okx,
            underlying_type: UnderlyingType::Perpetual,
        };
        let limiters = order_rate_limiters(&HashSet::from([spot, perpetual, okx]));
        assert!(limiters.contains(spot));
        assert!(limiters.contains(perpetual));
        assert!(!limiters.contains(okx));
    }

    #[tokio::test]
    async fn busy_poll_command_ring_and_binance_shutdown_during_key_fetch_exit_cleanly() {
        use leyline::gnosis::binance::BinanceApiKey;

        struct PendingKeyProvider;
        impl BinanceKeyProvider for PendingKeyProvider {
            async fn fetch_binance_key(&self, _demo: bool) -> Result<BinanceApiKey> {
                pending().await
            }
        }

        let (mut command_sender, command_receiver) = spsc_channel(8);
        let router = CommandRouter::new();
        let events = Mutex::new(Vec::new());
        let (shutdown_sender, mut shutdown_receiver) = watch::channel(false);

        command_sender
            .try_send(sample_command(Exchange::Okx, 88))
            .expect("fits");
        let driver = tokio::spawn(async move {
            drive_command_ring(
                command_receiver,
                &router,
                &|event| events.lock().expect("lock").push(event),
                &mut shutdown_receiver,
            )
            .await;
            events.into_inner().expect("lock")
        });
        yield_now().await;
        yield_now().await;
        shutdown_sender.send(true).expect("receiver alive");
        let captured = driver.await.expect("driver exits cleanly");
        assert_eq!(
            vec![ExecutionEvent::CommandNotSent {
                request_id: NonZeroU64::new(88).expect("nonzero"),
            }],
            captured
        );

        let (_binance_cmd_tx, binance_cmd_rx) = spsc_channel(4);
        let (binance_evt_tx, _binance_evt_rx) = spsc_channel(4);
        let mut handle = spawn_execution_worker(ExecutionWorkerInit {
            venue_market_keys: HashSet::from([VenueMarketKey {
                exchange: Exchange::Binance,
                underlying_type: UnderlyingType::Perpetual,
            }]),
            demo: true,
            speed_mode: SpeedMode::LowSpeed,
            execution_cpu_option: None,
            housekeeping_runtime: Handle::current(),
            key_provider: PendingKeyProvider,
            command_receiver: binance_cmd_rx,
            event_sender: binance_evt_tx,
        })
        .expect("binance worker spawns");
        handle.shutdown_and_join();
    }
}
