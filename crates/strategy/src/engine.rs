//! Deterministic Sans-I/O hot-path engines running on Hot Core 1 (`poller`).
//!
//! Neither `ConsumerCore` nor `TradingCore` touches OS sockets, Tokio runtimes or `/dev/shm`
//! directly: market data arrives through [`MarketDataSource`] and execution events arrive through
//! lock-free SPSC rings, keeping the steady-state hot loop 100% userspace and 100% unit-testable.

// AI TODO: 我对文件内容, 逻辑实现没有异议, 但是文件名我不喜欢, 当前我们有engine.rs和framework.rs, 这两个读起来几乎是一样的, 我建议
// 把engine.rs改名成hot cores.rs, framework.rs改名成launch.rs
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::Result;

use crate::order_manager::OrderManager;
use crate::position_manager::PositionManager;
use crate::protocol::ExecutionEvent;
use crate::spsc::SpscReceiver;
use crate::strategy_trait::{ExecutionContext, MarketDataConsumer, Strategy};
use layline::shared_memory::MarketDataReader;
use layline::time::Clock;
use layline::types::{InstrumentRules, MarketData};

/// Bounds how many execution events are drained before checking market data rings so an execution
/// burst cannot starve ring consumption indefinitely.
const MAX_EXECUTION_EVENTS_PER_TICK: usize = 64;
/// Calls `on_idle` once every 1024 empty spins (avoiding a clock read on 1023 of 1024 idle spins).
const IDLE_CHECK_SPIN_MASK: u64 = 0x3FF;
/// Checks the cooperative shutdown flag once every 256 spins.
const SHUTDOWN_CHECK_SPIN_MASK: u64 = 0xFF;

/// Source of shared-memory market data for Hot Core 1.
pub trait MarketDataSource {
    fn poll<OnData: FnMut(MarketData, NonZeroU64)>(&mut self, on_data: OnData) -> Result<usize>;
}

impl MarketDataSource for MarketDataReader {
    fn poll<OnData: FnMut(MarketData, NonZeroU64)>(&mut self, on_data: OnData) -> Result<usize> {
        MarketDataReader::poll(self, on_data)
    }
}

/// Hot Core 1 loop driver for read-only market data consumers.
pub struct ConsumerCore<Source, TimeSource> {
    market_data_source: Source,
    clock: TimeSource,
    spin_count: u64,
}

impl<Source: MarketDataSource, TimeSource: Clock> ConsumerCore<Source, TimeSource> {
    pub fn new(market_data_source: Source, clock: TimeSource) -> Self {
        Self {
            market_data_source,
            clock,
            spin_count: 0,
        }
    }

    pub fn start(&mut self, consumer: &mut impl MarketDataConsumer) {
        consumer.on_start();
    }

    /// Executes one deterministic iteration of the consumer loop.
    pub fn poll_once(&mut self, consumer: &mut impl MarketDataConsumer) -> Result<usize> {
        let handled = self
            .market_data_source
            .poll(|data, received_at_nanoseconds| {
                consumer.on_market_data(&data, received_at_nanoseconds);
            })?;
        self.spin_count = self.spin_count.wrapping_add(1);
        if handled > 0 || (self.spin_count & IDLE_CHECK_SPIN_MASK) == 0 {
            consumer.on_idle(self.clock.now());
        }
        Ok(handled)
    }

    /// Runs until `shutdown_flag` is set, invoking `on_start` once before polling and one final
    /// `on_idle` before returning.
    pub fn run_until(
        &mut self,
        consumer: &mut impl MarketDataConsumer,
        shutdown_flag: &AtomicBool,
    ) -> Result<()> {
        self.start(consumer);
        let mut loop_counter = 0u64;
        loop {
            if (loop_counter & SHUTDOWN_CHECK_SPIN_MASK) == 0
                && shutdown_flag.load(Ordering::Acquire)
            {
                consumer.on_idle(self.clock.now());
                return Ok(());
            }
            let handled = self.poll_once(consumer)?;
            if handled > 0 && shutdown_flag.load(Ordering::Acquire) {
                return Ok(());
            }
            loop_counter = loop_counter.wrapping_add(1);
        }
    }
}

/// Hot Core 1 loop driver for trading strategies.
///
/// Synchronizes `OrderManager` and `PositionManager` from Core 2's SPSC event ring **before**
/// notifying `Strategy` callbacks or dispatching the next batch of market data.
pub struct TradingCore<Source, TimeSource> {
    order_manager: OrderManager,
    position_manager: PositionManager,
    event_receiver: SpscReceiver<ExecutionEvent>,
    rules_receiver: SpscReceiver<InstrumentRules>,
    market_data_source: Source,
    clock: TimeSource,
    spin_count: u64,
}

impl<Source: MarketDataSource, TimeSource: Clock> TradingCore<Source, TimeSource> {
    pub fn new(
        order_manager: OrderManager,
        position_manager: PositionManager,
        event_receiver: SpscReceiver<ExecutionEvent>,
        rules_receiver: SpscReceiver<InstrumentRules>,
        market_data_source: Source,
        clock: TimeSource,
    ) -> Self {
        Self {
            order_manager,
            position_manager,
            event_receiver,
            rules_receiver,
            market_data_source,
            clock,
            spin_count: 0,
        }
    }

    pub fn order_manager(&self) -> &OrderManager {
        &self.order_manager
    }

    pub fn position_manager(&self) -> &PositionManager {
        &self.position_manager
    }

    pub fn start(&mut self, strategy: &mut impl Strategy) {
        let mut context = ExecutionContext {
            order_manager: &mut self.order_manager,
            position_manager: &self.position_manager,
        };
        strategy.on_start(&mut context);
    }

    /// Executes one deterministic tick on Hot Core 1:
    /// 1. Applies any updated `InstrumentRules`;
    /// 2. Drains up to `MAX_EXECUTION_EVENTS_PER_TICK` normalized events from Core 2, updating
    ///    `OrderManager` / `PositionManager` first and firing `Strategy` notifications second;
    /// 3. Polls shared-memory market data rings;
    /// 4. Periodically invokes `Strategy::on_idle`.
    pub fn poll_once(&mut self, strategy: &mut impl Strategy) -> Result<usize> {
        while let Some(updated_rules) = self.rules_receiver.try_recv() {
            self.order_manager.update_instrument_rules(updated_rules);
        }

        let mut events_processed = 0usize;
        while events_processed < MAX_EXECUTION_EVENTS_PER_TICK {
            let Some(event) = self.event_receiver.try_recv() else {
                break;
            };
            events_processed += 1;
            match event {
                ExecutionEvent::OrderEntryStatusChanged { market, ready } => {
                    self.order_manager.on_order_entry_status(market, ready);
                }
                ExecutionEvent::CommandSent { request_id } => {
                    self.order_manager.on_command_sent(request_id);
                }
                ExecutionEvent::CommandNotSent { request_id } => {
                    if let Some(order_event) = self.order_manager.on_command_not_sent(request_id) {
                        let mut context = ExecutionContext {
                            order_manager: &mut self.order_manager,
                            position_manager: &self.position_manager,
                        };
                        strategy.on_order_event(&order_event, &mut context);
                    }
                }
                ExecutionEvent::Order(update) => {
                    if let Some(order_event) = self.order_manager.on_order_update(update) {
                        let mut context = ExecutionContext {
                            order_manager: &mut self.order_manager,
                            position_manager: &self.position_manager,
                        };
                        strategy.on_order_event(&order_event, &mut context);
                    }
                }
                ExecutionEvent::Position(update) => {
                    self.position_manager.on_position_update(update);
                    let mut context = ExecutionContext {
                        order_manager: &mut self.order_manager,
                        position_manager: &self.position_manager,
                    };
                    strategy.on_position_update(&update, &mut context);
                }
            }
        }

        let market_data_handled = {
            let mut context = ExecutionContext {
                order_manager: &mut self.order_manager,
                position_manager: &self.position_manager,
            };
            self.market_data_source
                .poll(|data, received_at_nanoseconds| {
                    strategy.on_market_data(&data, received_at_nanoseconds, &mut context);
                })?
        };

        let total_work = events_processed + market_data_handled;
        self.spin_count = self.spin_count.wrapping_add(1);
        if total_work > 0 || (self.spin_count & IDLE_CHECK_SPIN_MASK) == 0 {
            let now = self.clock.now();
            let mut context = ExecutionContext {
                order_manager: &mut self.order_manager,
                position_manager: &self.position_manager,
            };
            strategy.on_idle(now, &mut context);
        }
        Ok(total_work)
    }

    pub fn run_until(
        &mut self,
        strategy: &mut impl Strategy,
        shutdown_flag: &AtomicBool,
    ) -> Result<()> {
        self.start(strategy);
        let mut loop_counter = 0u64;
        loop {
            if (loop_counter & SHUTDOWN_CHECK_SPIN_MASK) == 0
                && shutdown_flag.load(Ordering::Acquire)
            {
                let now = self.clock.now();
                let mut context = ExecutionContext {
                    order_manager: &mut self.order_manager,
                    position_manager: &self.position_manager,
                };
                strategy.on_idle(now, &mut context);
                return Ok(());
            }
            let work = self.poll_once(strategy)?;
            if work > 0 && shutdown_flag.load(Ordering::Acquire) {
                return Ok(());
            }
            loop_counter = loop_counter.wrapping_add(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Arc;

    use rust_decimal::{Decimal, dec};

    use super::*;
    use crate::order::{
        ClientOrderId, DesiredState, ExchangeReport, Order, OrderStatus, OrderType,
    };
    use crate::order_manager::{OrderEvent, OrderEventKind};
    use crate::position_manager::PositionUpdate;
    use crate::protocol::{OrderCommand, OrderUpdate, VenueMarketKey};
    use crate::spsc::spsc_channel;
    use layline::testing::{MockClock, test_bbo, test_instrument};
    use layline::types::{Currency, Exchange, Instrument, InstrumentRule, Side, UnderlyingType};

    const NOW_NANOSECONDS: NonZeroU64 =
        NonZeroU64::new(1_800_000_000_000_000_000).expect("nonzero");

    struct QueueMarketDataSource {
        batches: VecDeque<Vec<(MarketData, NonZeroU64)>>,
    }

    impl MarketDataSource for QueueMarketDataSource {
        fn poll<OnData: FnMut(MarketData, NonZeroU64)>(
            &mut self,
            mut on_data: OnData,
        ) -> Result<usize> {
            let Some(batch) = self.batches.pop_front() else {
                return Ok(0);
            };
            let count = batch.len();
            for (data, timestamp) in batch {
                on_data(data, timestamp);
            }
            Ok(count)
        }
    }

    fn spot_instrument() -> Instrument {
        test_instrument(
            Exchange::Binance,
            Currency::Btc,
            Currency::Usdt,
            UnderlyingType::Spot,
        )
    }

    fn rule() -> InstrumentRule {
        InstrumentRule {
            exchange_symbol: "BTCUSDT".to_owned(),
            price_step: dec!(0.01),
            quantity_step: dec!(0.001),
            minimum_quantity: dec!(0.001),
            minimum_notional_size: dec!(5),
        }
    }

    #[test]
    fn consumer_core_runs_start_market_data_idle_and_cooperative_shutdown() {
        struct ProbeConsumer {
            started: bool,
            received: usize,
            idles: usize,
            shutdown: Arc<AtomicBool>,
        }

        impl MarketDataConsumer for ProbeConsumer {
            fn on_start(&mut self) {
                self.started = true;
            }

            fn on_market_data(&mut self, _data: &MarketData, _received_at_nanoseconds: NonZeroU64) {
                self.received += 1;
            }

            fn on_idle(&mut self, _now_nanoseconds: NonZeroU64) {
                self.idles += 1;
                if self.idles >= 2 {
                    self.shutdown.store(true, Ordering::Release);
                }
            }
        }

        let shutdown = Arc::new(AtomicBool::new(false));
        let mut consumer = ProbeConsumer {
            started: false,
            received: 0,
            idles: 0,
            shutdown: Arc::clone(&shutdown),
        };
        let bbo = MarketData::Bbo(test_bbo(spot_instrument(), 1));
        let source = QueueMarketDataSource {
            batches: VecDeque::from([vec![(bbo, NOW_NANOSECONDS)]]),
        };
        let mut core = ConsumerCore::new(source, MockClock::new(NOW_NANOSECONDS));
        core.run_until(&mut consumer, &shutdown)
            .expect("consumer core exits cleanly");

        assert!(consumer.started);
        assert_eq!(1, consumer.received);
        assert!(consumer.idles >= 2);
    }

    #[test]
    fn trading_core_synchronizes_framework_state_before_firing_strategy_callbacks() {
        struct VerifyingStrategy {
            instrument: Instrument,
            started: bool,
            saw_terminal_removed_in_callback: bool,
            observed_position_in_callback: Decimal,
            idles: usize,
            shutdown: Arc<AtomicBool>,
        }

        impl Strategy for VerifyingStrategy {
            fn on_start(&mut self, _context: &mut ExecutionContext<'_>) {
                self.started = true;
            }

            fn on_market_data(
                &mut self,
                _data: &MarketData,
                _received_at_nanoseconds: NonZeroU64,
                context: &mut ExecutionContext<'_>,
            ) {
                let order = Order {
                    client_order_id: ClientOrderId::new("mm-1").expect("valid"),
                    desired_state: DesiredState::Live,
                    filled_size: dec!(0),
                    instrument: self.instrument,
                    order_id: None,
                    order_type: OrderType::Limit,
                    post_only: true,
                    price: dec!(100.00),
                    reduce_only: false,
                    side: Side::Buy,
                    size: dec!(0.100),
                    status: OrderStatus::New,
                    waiting_amend: None,
                    waiting_cancel: None,
                    waiting_place: None,
                };
                context
                    .order_manager
                    .place(order)
                    .expect("market is ready and rules are installed");
            }

            fn on_order_event(&mut self, event: &OrderEvent, context: &mut ExecutionContext<'_>) {
                if matches!(
                    event.kind,
                    OrderEventKind::Exchange(ExchangeReport::OrderFilled)
                ) {
                    // Crucial invariant: terminal order was already removed from OrderManager
                    // BEFORE `on_order_event` fired, while `event.order` carries the Filled snapshot.
                    self.saw_terminal_removed_in_callback =
                        context.order_manager.in_flight_orders().is_empty()
                            && event.order.status == OrderStatus::Filled;
                }
            }

            fn on_position_update(
                &mut self,
                _update: &PositionUpdate,
                context: &mut ExecutionContext<'_>,
            ) {
                // Crucial invariant: PositionManager already reflects the update inside the callback.
                self.observed_position_in_callback =
                    context.position_manager.perpetual_position(self.instrument);
                self.shutdown.store(true, Ordering::Release);
            }

            fn on_idle(
                &mut self,
                _now_nanoseconds: NonZeroU64,
                _context: &mut ExecutionContext<'_>,
            ) {
                self.idles += 1;
            }
        }

        let target_instrument = spot_instrument();
        let (command_sender, mut command_receiver) = spsc_channel(8);
        let (mut event_sender, event_receiver) = spsc_channel(8);
        let (mut rules_sender, rules_receiver) = spsc_channel(4);

        let order_manager = OrderManager::new(command_sender, InstrumentRules::new());
        let position_manager = PositionManager::new();
        let bbo = MarketData::Bbo(test_bbo(target_instrument, 1));
        let source = QueueMarketDataSource {
            batches: VecDeque::from([vec![(bbo, NOW_NANOSECONDS)]]),
        };
        let mut core = TradingCore::new(
            order_manager,
            position_manager,
            event_receiver,
            rules_receiver,
            source,
            MockClock::new(NOW_NANOSECONDS),
        );

        let shutdown = Arc::new(AtomicBool::new(false));
        let mut strategy = VerifyingStrategy {
            instrument: target_instrument,
            started: false,
            saw_terminal_removed_in_callback: false,
            observed_position_in_callback: Decimal::ZERO,
            idles: 0,
            shutdown: Arc::clone(&shutdown),
        };

        // Tick 1: deliver rules + OrderEntry ready + BBO -> strategy places `mm-1`.
        rules_sender
            .try_send(InstrumentRules::from([(target_instrument, rule())]))
            .expect("rules fit");
        event_sender
            .try_send(ExecutionEvent::OrderEntryStatusChanged {
                market: VenueMarketKey::of(target_instrument),
                ready: true,
            })
            .expect("event fits");
        core.start(&mut strategy);
        core.poll_once(&mut strategy).expect("tick 1 succeeds");
        assert!(strategy.started);

        let Some(OrderCommand::Place(placed)) = command_receiver.try_recv() else {
            panic!("expected Place command");
        };

        // Tick 2: deliver CommandSent + OrderFilled + PositionUpdate -> shuts down cleanly.
        event_sender
            .try_send(ExecutionEvent::CommandSent {
                request_id: placed.request_id,
            })
            .expect("event fits");
        event_sender
            .try_send(ExecutionEvent::Order(OrderUpdate {
                instrument: target_instrument,
                client_order_id: placed.client_order_id,
                order_id_option: Some("777".to_owned()),
                request_id_option: Some(placed.request_id),
                exchange_report: ExchangeReport::OrderFilled,
            }))
            .expect("event fits");
        event_sender
            .try_send(ExecutionEvent::Position(PositionUpdate::Perpetual {
                instrument: target_instrument,
                size: dec!(0.100),
            }))
            .expect("event fits");

        core.run_until(&mut strategy, &shutdown)
            .expect("run_until exits once shutdown is set");

        assert!(strategy.saw_terminal_removed_in_callback);
        assert_eq!(dec!(0.100), strategy.observed_position_in_callback);
        assert!(core.order_manager().in_flight_orders().is_empty());
        assert_eq!(
            dec!(0.100),
            core.position_manager()
                .perpetual_position(target_instrument)
        );
    }
}
