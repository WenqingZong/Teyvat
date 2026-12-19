//! Checks that the CPU affinity configured for the market data provider and its strategies fits
//! the machine this binary runs on.

use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::{Result, ensure};
use clap::Parser;
use tracing::{error, info, warn};

use layline::affinity::{Topology, validate_layouts};
use layline::logging::init_tracing;
use market_data_provider::config::MarketDataProviderConfig;
use strategy::config::StrategyConfig;

#[derive(Parser)]
#[command(about = "Checks provider and strategy CPU affinity against this machine")]
struct Arguments {
    /// The market_data_provider.toml whose affinity is checked.
    #[arg(long, value_name = "PATH")]
    // AI TODO: 这里, 你可能对需求理解有误, 为什么mdp的config文件是Option可选项? 它(和策略都)应该是必选的
    market_data_provider: Option<PathBuf>,
    /// A strategy.toml (latency_analyzer, market_data_recorder, etc.) whose affinity is checked;
    /// repeat for every strategy on the host.
    #[arg(long = "strategy", value_name = "PATH")]
    strategies: Vec<PathBuf>,
}

fn main() -> ExitCode {
    let _log_guard = init_tracing();
    let arguments = Arguments::parse();
    match validate(&arguments) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            error!("{error:#}");
            ExitCode::FAILURE
        }
    }
}

fn validate(arguments: &Arguments) -> Result<()> {
    ensure!(
        arguments.market_data_provider.is_some() || !arguments.strategies.is_empty(),
        "provide --market-data-provider and/or at least one --strategy config"
    );
    let mut layouts = Vec::new();
    if let Some(path) = &arguments.market_data_provider {
        let config = MarketDataProviderConfig::load(path)?;
        match &config.affinity {
            Some(affinity) => layouts.push(affinity.layout()),
            None => warn!(
                "{} has no [affinity]; the provider's threads are not confined",
                path.display()
            ),
        }
    }
    for path in &arguments.strategies {
        let config = StrategyConfig::load(path)?;
        match &config.affinity {
            Some(affinity) => layouts.push(affinity.layout(&config.strategy_name)),
            None => warn!(
                "{} has no [affinity]; its threads are not confined",
                path.display()
            ),
        }
    }
    if layouts.is_empty() {
        warn!("none of the supplied configs has an [affinity] table; nothing to validate");
        return Ok(());
    }
    let topology = Topology::host()?;
    validate_layouts(&topology, &layouts)?;
    for layout in &layouts {
        let roles = layout
            .hot_roles
            .iter()
            .map(|role| format!("{}@{}", role.name, role.cpu))
            .collect::<Vec<_>>();
        let roles = roles.join(", ");
        info!(
            "{}: NUMA node {}, housekeeping {}, hot roles [{}]",
            layout.service, layout.numa_node, layout.housekeeping, roles
        );
    }
    info!("affinity is valid on this host");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_input_config_is_refused() {
        let arguments = Arguments {
            market_data_provider: None,
            strategies: Vec::new(),
        };
        assert!(validate(&arguments).is_err());
    }
}
