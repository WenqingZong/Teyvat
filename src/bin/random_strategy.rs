use std::collections::HashMap;
use std::num::NonZeroU64;
use std::panic::set_hook;
use std::path::PathBuf;
use std::process::{ExitCode, exit};
use std::sync::Mutex;

use clap::Parser;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::{Decimal, dec};
use tracing::{error, info, warn};
use tracing_appender::non_blocking::WorkerGuard;

use layline::logging::init_tracing;
use layline::time::get_current_timestamp_nanoseconds;
use layline::types::{Exchange, Instrument, InstrumentRule, MarketData, Side, UnderlyingType};
use strategy::Strategy;
use strategy::config::StrategyConfig;
use strategy::framework::{self, StrategyNonHotPathRuntime};
use strategy::order::{DesiredState, Order, OrderStatus, OrderType};
use strategy::order_manager::OrderManager;
use strategy::position_manager::PositionManager;

const OPERATION_INTERVAL_NANOSECONDS: u64 = 2_000_000_000;
const MAX_ORDER_NOTIONAL_SIZE: Decimal = dec!(10);
const PRICE_OFFSET_TICKS: u64 = 5;

static LOG_GUARD: Mutex<Option<WorkerGuard>> = Mutex::new(None);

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
    last_operation_nanoseconds: Option<NonZeroU64>,
}

impl Strategy for RandomStrategy {
    fn on_market_data(
        &mut self,
        data: &MarketData,
        received_at_nanoseconds: NonZeroU64,
        order_manager: &mut OrderManager,
        _position_manager: &PositionManager,
    ) {
        let MarketData::Bbo(bbo) = data else {
            return;
        };
        if bbo.instrument.exchange != Exchange::Binance {
            return;
        }
        self.bbo_by_instrument
            .insert(bbo.instrument, (bbo.bid_price, bbo.ask_price));

        let Some(last_operation) = self.last_operation_nanoseconds else {
            self.last_operation_nanoseconds = Some(received_at_nanoseconds);
            return;
        };
        if received_at_nanoseconds
            .get()
            .saturating_sub(last_operation.get())
            < OPERATION_INTERVAL_NANOSECONDS
        {
            return;
        }
        self.last_operation_nanoseconds = Some(received_at_nanoseconds);
        self.perform_operation(order_manager);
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
                if rand::random_range(0..2) == 0 {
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

        let cancel_selected = rand::random_range(0..2) == 0;
        if cancel_selected
            && let Some(client_order_id) = random_in_flight_order_id(order_manager, instrument)
        {
            match order_manager.cancel(&client_order_id) {
                Ok(()) => info!("random strategy canceled order {client_order_id} on {instrument}"),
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
        let side = if rand::random_range(0..2) == 0 {
            Side::Buy
        } else {
            Side::Sell
        };
        let order_type = if rand::random_range(0..2) == 0 {
            OrderType::Limit
        } else {
            OrderType::Market
        };
        let price = match order_type {
            OrderType::Limit => {
                let offset_ticks: u64 = rand::random_range(0..=PRICE_OFFSET_TICKS);
                let offset = Decimal::from(offset_ticks);
                let raw_price = match side {
                    Side::Buy => best_bid - rule.price_step * offset,
                    Side::Sell => best_ask + rule.price_step * offset,
                };
                if raw_price <= Decimal::ZERO {
                    rule.price_step
                } else {
                    raw_price
                }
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
        let client_order_id = get_current_timestamp_nanoseconds().get().to_string();
        let order = Order {
            client_order_id: client_order_id.clone(),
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

fn random_in_flight_order_id(
    order_manager: &OrderManager,
    instrument: Instrument,
) -> Option<String> {
    let candidates = order_manager
        .in_flight_orders()
        .values()
        .filter(|order| order.instrument == instrument && order.waiting_cancel.is_none())
        .collect::<Vec<_>>();
    if candidates.is_empty() {
        return None;
    }
    let index = rand::random_range(0..candidates.len());
    candidates
        .get(index)
        .map(|order| order.client_order_id.clone())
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
    *LOG_GUARD
        .lock()
        .expect("nothing panics while holding LOG_GUARD") = Some(init_tracing());
    exit_on_panic();
    let config = match StrategyConfig::load(&arguments.config) {
        Ok(config) => config,
        Err(error) => {
            error!("fatal: {error:#}");
            flush_logs_and_exit(1);
        }
    };
    if !config.demo {
        panic!("random_strategy only runs with demo = true");
    }
    let runtime = match StrategyNonHotPathRuntime::start(&config, shutdown) {
        Ok(runtime) => runtime,
        Err(error) => {
            error!("fatal: {error:#}");
            flush_logs_and_exit(1);
        }
    };
    let mut strategy = RandomStrategy::default();
    match framework::run(&config, &mut strategy, runtime) {
        Ok(()) => flush_logs_and_exit(0),
        Err(error) => {
            error!("fatal: {error:#}");
            flush_logs_and_exit(1);
        }
    }
}

fn exit_on_panic() {
    set_hook(Box::new(|panic_info| {
        error!("fatal panic: {panic_info}");
        flush_logs_and_exit(1);
    }));
}

fn shutdown() {
    flush_logs_and_exit(0);
}

fn flush_logs_and_exit(code: i32) -> ! {
    if let Ok(mut log_guard_option) = LOG_GUARD.lock() {
        drop(log_guard_option.take());
    }
    exit(code);
}

#[cfg(test)]
mod tests {
    use rust_decimal::dec;

    use super::*;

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
    }

    #[test]
    fn random_quantity_skips_when_the_minimum_notional_exceeds_the_limit() {
        let mut expensive_rule = rule();
        expensive_rule.minimum_notional_size = dec!(11);
        assert!(random_quantity(dec!(100), &expensive_rule).is_none());
    }
}
