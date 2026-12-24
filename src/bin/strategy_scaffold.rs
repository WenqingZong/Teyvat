use std::collections::HashSet;
use std::num::NonZeroU64;
use std::panic::set_hook;
use std::path::PathBuf;
use std::process::{ExitCode, exit};
use std::sync::Mutex;

use clap::Parser;
use tracing::{error, info};
use tracing_appender::non_blocking::WorkerGuard;

use layline::logging::init_tracing;
use layline::types::{MarketData, Topic};
use strategy::Strategy;
use strategy::config::StrategyConfig;
use strategy::framework::{self, StrategyNonHotPathRuntime};
use strategy::order_manager::OrderManager;
use strategy::position_manager::PositionManager;

static LOG_GUARD: Mutex<Option<WorkerGuard>> = Mutex::new(None);

#[derive(Parser)]
#[command(about = "Development scaffold for the strategy execution framework")]
struct Arguments {
    /// TOML config shared by every strategy.
    #[arg(long, default_value = "strategy.toml")]
    config: PathBuf,
}

#[derive(Default)]
struct ScaffoldStrategy {
    seen_topics: HashSet<Topic>,
}

impl Strategy for ScaffoldStrategy {
    fn on_market_data(
        &mut self,
        data: &MarketData,
        _received_at_nanoseconds: NonZeroU64,
        _order_manager: &mut OrderManager,
        _position_manager: &PositionManager,
    ) {
        let topic = data.topic();
        if self.seen_topics.insert(topic) {
            info!("scaffold strategy received its first market data for {topic}");
        }
    }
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
    let runtime = match StrategyNonHotPathRuntime::start(&config, shutdown) {
        Ok(runtime) => runtime,
        Err(error) => {
            error!("fatal: {error:#}");
            flush_logs_and_exit(1);
        }
    };
    let mut strategy = ScaffoldStrategy::default();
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
