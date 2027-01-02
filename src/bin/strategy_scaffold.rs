//! Development scaffold for the strategy execution framework.
//!
//! It subscribes to configured market data, connects the private user-data streams through the
//! framework's execution core, exposes the local control API and runs a placeholder position
//! manager. It is a starting point for new strategies.

use std::collections::HashSet;
use std::num::NonZeroU64;
use std::path::PathBuf;
use std::process::ExitCode;

use clap::Parser;
use tracing::{error, info};

use leyline::build::{GIT_COMMIT_HASH, build_profile};
use leyline::logging::init_tracing;
use leyline::types::{MarketData, Topic};
use morax::config::StrategyConfig;
use morax::launch::{self, StrategyNonHotPathRuntime, install_panic_hook};
use morax::{ExecutionContext, Strategy};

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
        _context: &mut ExecutionContext<'_>,
    ) {
        let topic = data.topic();
        if self.seen_topics.insert(topic) {
            info!("scaffold strategy received its first market data for {topic}");
        }
    }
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
    let runtime = match StrategyNonHotPathRuntime::start(&config) {
        Ok(runtime) => runtime,
        Err(error) => {
            error!("fatal: {error:#}");
            return ExitCode::FAILURE;
        }
    };
    let mut strategy = ScaffoldStrategy::default();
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
    use super::*;
    use leyline::testing::{test_bbo, test_instrument};
    use leyline::types::{Currency, Exchange, UnderlyingType};
    use morax::order_manager::OrderManager;
    use morax::position_manager::PositionManager;

    #[test]
    fn scaffold_records_each_topic_once_and_parses_default_arguments() {
        let arguments = Arguments::try_parse_from(["strategy_scaffold"]).expect("defaults parse");
        assert_eq!(PathBuf::from("strategy.toml"), arguments.config);

        let instrument = test_instrument(
            Exchange::Binance,
            Currency::Btc,
            Currency::Usdt,
            UnderlyingType::Spot,
        );
        let bbo = MarketData::Bbo(test_bbo(instrument, 1));
        let now = NonZeroU64::new(1_800_000_000_000_000_000).expect("nonzero");
        let mut order_manager = OrderManager::default();
        let position_manager = PositionManager::default();
        let mut context = ExecutionContext {
            order_manager: &mut order_manager,
            position_manager: &position_manager,
        };
        let mut strategy = ScaffoldStrategy::default();
        strategy.on_market_data(&bbo, now, &mut context);
        strategy.on_market_data(&bbo, now, &mut context);
        assert_eq!(1, strategy.seen_topics.len());
    }
}
