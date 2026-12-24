use std::collections::HashSet;
use std::num::NonZeroU64;
use std::path::PathBuf;
use std::process::ExitCode;

use clap::Parser;
use tracing::{error, info};

use layline::logging::init_tracing;
use layline::types::{MarketData, Topic};
use strategy::Strategy;
use strategy::config::StrategyConfig;
use strategy::framework;
use strategy::order_manager::OrderManager;
use strategy::position_manager::PositionManager;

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
    let _log_guard = init_tracing();
    let config = match StrategyConfig::load(&arguments.config) {
        Ok(config) => config,
        Err(error) => {
            error!("fatal: {error:#}");
            return ExitCode::FAILURE;
        }
    };
    let mut strategy = ScaffoldStrategy::default();
    match framework::run(&config, &mut strategy) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            error!("fatal: {error:#}");
            ExitCode::FAILURE
        }
    }
}
