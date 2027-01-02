//! Development strategy that places and cancels random orders on the demo environment.
//!
//! It demonstrates the strategy framework's order entry path and is intended for verification
//! against a demo account, not for live trading. Exchange responses are currently logged rather
//! than parsed.

use std::collections::HashMap;
use std::num::NonZeroU64;
use std::path::PathBuf;
use std::process::ExitCode;

use clap::Parser;
use rand::seq::IteratorRandom;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::{Decimal, dec};
use tracing::{error, info, warn};

use leyline::build::{GIT_COMMIT_HASH, build_profile};
use leyline::logging::init_tracing;
use leyline::time::get_current_timestamp_nanoseconds;
use leyline::types::{Exchange, Instrument, InstrumentRule, MarketData, Side, UnderlyingType};
use morax::config::StrategyConfig;
use morax::launch::{self, StrategyNonHotPathRuntime, install_panic_hook};
use morax::order::{ClientOrderId, DesiredState, Order, OrderStatus, OrderType};
use morax::order_manager::OrderManager;
use morax::{ExecutionContext, Strategy};

const OPERATION_INTERVAL_NANOSECONDS: u64 = 2_000_000_000;
const MAX_ORDER_NOTIONAL_SIZE: Decimal = dec!(10);
const PRICE_OFFSET_TICKS: u64 = 5;

#[derive(Parser)]
#[command(about = "Random demo trading strategy that exercises order placement and cancellation")]
struct Arguments {
    /// TOML config shared by every strategy.
    #[arg(long, default_value = "strategy.toml")]
    config: PathBuf,
}

#[derive(Default)]
struct RandomStrategy {
    bbo_by_instrument: HashMap<Instrument, (Decimal, Decimal)>,
    last_operation_nanoseconds_option: Option<NonZeroU64>,
}

impl Strategy for RandomStrategy {
    fn on_market_data(
        &mut self,
        data: &MarketData,
        received_at_nanoseconds: NonZeroU64,
        context: &mut ExecutionContext<'_>,
    ) {
        let MarketData::Bbo(bbo) = data else {
            return;
        };
        if bbo.instrument.exchange != Exchange::Binance {
            return;
        }
        self.bbo_by_instrument.insert(
            bbo.instrument,
            (bbo.bid_price.to_decimal(), bbo.ask_price.to_decimal()),
        );

        let Some(last_operation) = self.last_operation_nanoseconds_option else {
            self.last_operation_nanoseconds_option = Some(received_at_nanoseconds);
            return;
        };
        if received_at_nanoseconds
            .get()
            .saturating_sub(last_operation.get())
            < OPERATION_INTERVAL_NANOSECONDS
        {
            return;
        }
        self.last_operation_nanoseconds_option = Some(received_at_nanoseconds);
        self.perform_operation(context.order_manager);
    }
}

impl RandomStrategy {
    fn perform_operation(&mut self, order_manager: &mut OrderManager) {
        let (spot_instruments, perpetual_instruments) = self.instruments_by_underlying_type();
        let instruments = match (
            spot_instruments.is_empty(),
            perpetual_instruments.is_empty(),
        ) {
            (false, false) => {
                if rand::random::<bool>() {
                    &spot_instruments
                } else {
                    &perpetual_instruments
                }
            }
            (false, true) => &spot_instruments,
            (true, false) => &perpetual_instruments,
            (true, true) => return,
        };
        let instrument = instruments[rand::random_range(0..instruments.len())];
        let (best_bid, best_ask) = self
            .bbo_by_instrument
            .get(&instrument)
            .copied()
            .expect("the instrument came from the BBO map");

        let cancel_selected = rand::random::<bool>();
        if cancel_selected
            && let Some(client_order_id) = random_in_flight_order_id(order_manager, instrument)
        {
            match order_manager.cancel(client_order_id) {
                Ok(_) => info!("random strategy canceled order {client_order_id} on {instrument}"),
                Err(error) => warn!("random strategy could not cancel {client_order_id}: {error}"),
            }
            return;
        }
        self.place_random_order(order_manager, instrument, best_bid, best_ask);
    }

    fn place_random_order(
        &self,
        order_manager: &mut OrderManager,
        instrument: Instrument,
        best_bid: Decimal,
        best_ask: Decimal,
    ) {
        let Some(rule) = order_manager.instrument_rule(instrument).cloned() else {
            return;
        };
        let side = if rand::random::<bool>() {
            Side::Buy
        } else {
            Side::Sell
        };
        let order_type = if rand::random::<bool>() {
            OrderType::Limit
        } else {
            OrderType::Market
        };
        let price = match order_type {
            OrderType::Limit => {
                let offset_ticks: u64 = rand::random_range(0..=PRICE_OFFSET_TICKS);
                snap_limit_price(side, best_bid, best_ask, rule.price_step, offset_ticks)
            }
            OrderType::Market => Decimal::ZERO,
        };
        let notional_price = if price > Decimal::ZERO {
            price
        } else {
            best_bid.max(best_ask)
        };
        let Some(size) = random_quantity(notional_price, &rule) else {
            info!(
                "random strategy skipped {instrument}: no quantity under {MAX_ORDER_NOTIONAL_SIZE} USDT satisfies the exchange limits"
            );
            return;
        };
        let client_order_id = ClientOrderId::from(get_current_timestamp_nanoseconds());
        let order = Order {
            client_order_id,
            desired_state: DesiredState::Live,
            filled_size: Decimal::ZERO,
            instrument,
            order_id: None,
            order_type,
            post_only: false,
            price,
            reduce_only: false,
            side,
            size,
            status: OrderStatus::New,
            waiting_amend: None,
            waiting_cancel: None,
            waiting_place: None,
        };
        info!(
            "random strategy placing {order_type:?} {side:?} order {client_order_id} on {instrument}: price={price}, size={size}, reference_price={notional_price}"
        );
        if let Err(error) = order_manager.place(order) {
            warn!("random strategy could not place order {client_order_id}: {error}");
        }
    }

    fn instruments_by_underlying_type(&self) -> (Vec<Instrument>, Vec<Instrument>) {
        let mut spot_instruments = Vec::new();
        let mut perpetual_instruments = Vec::new();
        for instrument in self.bbo_by_instrument.keys() {
            match instrument.underlying_type {
                UnderlyingType::Spot => spot_instruments.push(*instrument),
                UnderlyingType::Perpetual => perpetual_instruments.push(*instrument),
            }
        }
        (spot_instruments, perpetual_instruments)
    }
}

fn snap_limit_price(
    side: Side,
    best_bid: Decimal,
    best_ask: Decimal,
    price_step: Decimal,
    offset_ticks: u64,
) -> Decimal {
    let offset = Decimal::from(offset_ticks);
    let raw_price = match side {
        Side::Buy => best_bid - price_step * offset,
        Side::Sell => best_ask + price_step * offset,
    };
    if raw_price <= Decimal::ZERO {
        return price_step;
    }
    if price_step <= Decimal::ZERO {
        return raw_price;
    }
    (raw_price / price_step).floor() * price_step
}

fn random_in_flight_order_id(
    order_manager: &OrderManager,
    instrument: Instrument,
) -> Option<ClientOrderId> {
    order_manager
        .in_flight_orders()
        .values()
        .filter(|order| order.instrument == instrument && order.waiting_cancel.is_none())
        .map(|order| order.client_order_id)
        .choose(&mut rand::rng())
}

fn random_quantity(price: Decimal, rule: &InstrumentRule) -> Option<Decimal> {
    if price <= Decimal::ZERO || rule.quantity_step <= Decimal::ZERO {
        return None;
    }
    let minimum_size = rule
        .minimum_quantity
        .max(rule.minimum_notional_size / price);
    let minimum_units = (minimum_size / rule.quantity_step).ceil().to_u64()?;
    let maximum_units = (MAX_ORDER_NOTIONAL_SIZE / price / rule.quantity_step)
        .floor()
        .to_u64()?;
    if maximum_units < minimum_units {
        return None;
    }
    let units = rand::random_range(minimum_units..=maximum_units);
    let quantity = rule.quantity_step * Decimal::from(units);
    if quantity * price > MAX_ORDER_NOTIONAL_SIZE {
        return None;
    }
    Some(quantity)
}

fn main() -> ExitCode {
    let arguments = Arguments::parse();
    let _log_guard = install_panic_hook(init_tracing());
    let build_profile = build_profile();
    info!("{build_profile} build of commit {GIT_COMMIT_HASH}");
    let config = match StrategyConfig::load(&arguments.config) {
        Ok(config) => config,
        Err(error) => {
            error!("fatal: {error:#}");
            return ExitCode::FAILURE;
        }
    };
    if !config.demo {
        panic!("random_strategy only runs with demo = true");
    }
    let runtime = match StrategyNonHotPathRuntime::start(&config) {
        Ok(runtime) => runtime,
        Err(error) => {
            error!("fatal: {error:#}");
            return ExitCode::FAILURE;
        }
    };
    let mut strategy = RandomStrategy::default();
    match launch::run_trading(&config, &mut strategy, runtime) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            error!("fatal: {error:#}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use std::mem::take;
    use std::time::Duration;

    use anyhow::Result;
    use rust_decimal::dec;

    use super::*;
    use leyline::rate_limit::{FixedWindow, RequestWeight};
    use leyline::shared_memory::PollOutcome;
    use leyline::testing::{MockClock, test_bbo, test_instrument, test_trade};
    use leyline::types::{Currency, InstrumentRules};
    use morax::order_rate_limit::{BucketCost, MarketOrderRateLimiter, OrderRateLimiters};
    use morax::poller_hot_core::{MarketDataSource, TradingCore};
    use morax::position_manager::PositionManager;
    use morax::protocol::{ExecutionEvent, VenueMarketKey};
    use morax::spsc::spsc_channel;

    fn test_rate_limiters(instruments: &[Instrument]) -> OrderRateLimiters {
        let unit_weight = RequestWeight::new(1).expect("nonzero");
        let by_market = instruments
            .iter()
            .map(|instrument| {
                (
                    VenueMarketKey::of(*instrument),
                    MarketOrderRateLimiter::new(
                        vec![FixedWindow::new(
                            RequestWeight::new(100).expect("nonzero"),
                            Duration::from_secs(10),
                        )],
                        vec![BucketCost {
                            bucket_index: 0,
                            weight: unit_weight,
                        }],
                        vec![BucketCost {
                            bucket_index: 0,
                            weight: unit_weight,
                        }],
                        vec![BucketCost {
                            bucket_index: 0,
                            weight: unit_weight,
                        }],
                    ),
                )
            })
            .collect();
        OrderRateLimiters::new(by_market)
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
    fn random_quantity_never_exceeds_the_notional_limit() {
        for _ in 0..100 {
            let quantity = random_quantity(dec!(100), &rule()).expect("a quantity fits");
            assert!(quantity >= dec!(0.05));
            assert!(quantity * dec!(100) <= MAX_ORDER_NOTIONAL_SIZE);
        }
        assert!(random_quantity(Decimal::ZERO, &rule()).is_none());
    }

    #[test]
    fn random_quantity_skips_when_the_minimum_notional_exceeds_the_limit() {
        let mut expensive_rule = rule();
        expensive_rule.minimum_notional_size = dec!(11);
        assert!(random_quantity(dec!(100), &expensive_rule).is_none());
    }

    #[test]
    fn random_strategy_places_and_cancels_orders_across_spot_and_perpetual_bbos() {
        let spot = test_instrument(
            Exchange::Binance,
            Currency::Btc,
            Currency::Usdt,
            UnderlyingType::Spot,
        );
        let perp = test_instrument(
            Exchange::Binance,
            Currency::Btc,
            Currency::Usdt,
            UnderlyingType::Perpetual,
        );
        let okx = test_instrument(
            Exchange::Okx,
            Currency::Btc,
            Currency::Usdt,
            UnderlyingType::Spot,
        );

        let (command_sender, mut command_receiver) = spsc_channel(128);
        let rules = InstrumentRules::from([(spot, rule()), (perp, rule())]);
        let mut order_manager =
            OrderManager::new(command_sender, rules, test_rate_limiters(&[spot, perp]));
        let position_manager = PositionManager::default();
        let mut strategy = RandomStrategy::default();

        let base_time = 1_800_000_000_000_000_000u64;
        let timestamp = |step: u64| {
            NonZeroU64::new(base_time + step * OPERATION_INTERVAL_NANOSECONDS).expect("nonzero")
        };

        // Non-BBO and non-Binance messages are ignored.
        {
            let mut context = ExecutionContext {
                order_manager: &mut order_manager,
                position_manager: &position_manager,
            };
            strategy.on_market_data(
                &MarketData::Trade(test_trade(spot, 1)),
                timestamp(0),
                &mut context,
            );
            strategy.on_market_data(
                &MarketData::Bbo(test_bbo(okx, 1)),
                timestamp(0),
                &mut context,
            );
        }
        assert!(strategy.bbo_by_instrument.is_empty());

        // Offline market rejects locally without panicking, and sub-interval BBOs are throttled.
        {
            let mut context = ExecutionContext {
                order_manager: &mut order_manager,
                position_manager: &position_manager,
            };
            strategy.on_market_data(
                &MarketData::Bbo(test_bbo(spot, 1)),
                timestamp(0),
                &mut context,
            );
            let sub_interval = NonZeroU64::new(base_time + 100).expect("nonzero");
            strategy.on_market_data(
                &MarketData::Bbo(test_bbo(perp, 2)),
                sub_interval,
                &mut context,
            );
            strategy.on_market_data(
                &MarketData::Bbo(test_bbo(spot, 3)),
                timestamp(1),
                &mut context,
            );
        }
        assert!(command_receiver.try_recv().is_none());

        struct BatchSource(Vec<(MarketData, NonZeroU64)>);
        impl MarketDataSource for BatchSource {
            fn poll<OnData: FnMut(&MarketData, NonZeroU64)>(
                &mut self,
                mut on_data: OnData,
            ) -> Result<PollOutcome> {
                let items = take(&mut self.0);
                let handled = items.len();
                for (data, time) in items {
                    on_data(&data, time);
                }
                Ok(PollOutcome {
                    handled,
                    has_more: false,
                })
            }
        }

        let mut batch = Vec::new();
        for step in 2..30 {
            let instrument = if step % 2 == 0 { spot } else { perp };
            batch.push((MarketData::Bbo(test_bbo(instrument, step)), timestamp(step)));
        }
        let (command_sender_2, mut command_receiver_2) = spsc_channel(128);
        let order_manager_2 = OrderManager::new(
            command_sender_2,
            InstrumentRules::from([(spot, rule()), (perp, rule())]),
            test_rate_limiters(&[spot, perp]),
        );
        let (mut event_sender_2, event_receiver_2) = spsc_channel(16);
        let (_rules_sender_2, rules_receiver_2) = spsc_channel(4);
        event_sender_2
            .try_send(ExecutionEvent::OrderEntryStatusChanged {
                market: VenueMarketKey::of(spot),
                ready: true,
            })
            .expect("fits");
        event_sender_2
            .try_send(ExecutionEvent::OrderEntryStatusChanged {
                market: VenueMarketKey::of(perp),
                ready: true,
            })
            .expect("fits");
        let mut core = TradingCore::new(
            order_manager_2,
            PositionManager::default(),
            event_receiver_2,
            rules_receiver_2,
            BatchSource(batch),
            MockClock::new(timestamp(2)),
        );
        core.poll_once(&mut strategy).expect("batch runs");
        assert!(command_receiver_2.try_recv().is_some());
        assert_eq!(
            dec!(0.01),
            snap_limit_price(Side::Buy, dec!(0.02), dec!(0.03), dec!(0.01), 5)
        );
    }
}
