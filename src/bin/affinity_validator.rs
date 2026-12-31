//! Checks that the CPU affinity configured for the market data provider and its strategies fits
//! the machine this binary runs on.
//!
//! Pass the provider's TOML file with `--market-data-provider` and every strategy's TOML file
//! with `--strategy`. The validator reads the real configuration files, so it needs the same
//! permissions as the services, but it only inspects them and never changes thread affinity.

use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::Result;
use clap::Parser;
use tracing::{error, info, warn};

use layline::affinity::{Topology, validate_layouts};
use layline::logging::init_tracing;
use market_data_provider::config::MarketDataProviderConfig;
use morax::config::StrategyConfig;

#[derive(Parser)]
#[command(about = "Checks provider and strategy CPU affinity against this machine")]
struct Arguments {
    /// The market_data_provider.toml whose affinity is checked.
    #[arg(long, value_name = "PATH")]
    market_data_provider: PathBuf,
    /// A strategy.toml (latency_analyzer, market_data_recorder, etc.) whose affinity is checked;
    /// repeat for every strategy on the host.
    #[arg(long = "strategy", value_name = "PATH", required = true)]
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
    let mut layouts = Vec::new();
    let provider_path = &arguments.market_data_provider;
    let config = MarketDataProviderConfig::load(provider_path)?;
    match &config.affinity {
        Some(affinity) => layouts.push(affinity.layout()),
        None => warn!(
            "{} has no [affinity]; the provider's threads are not confined",
            provider_path.display()
        ),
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
            .map(|role| format!("{}@{}", role.name, role.cpu.id))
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
    fn provider_and_strategy_arguments_are_required() {
        assert!(Arguments::try_parse_from(["affinity_validator"]).is_err());
        assert!(
            Arguments::try_parse_from([
                "affinity_validator",
                "--market-data-provider",
                "provider.toml"
            ])
            .is_err()
        );
        assert!(
            Arguments::try_parse_from(["affinity_validator", "--strategy", "strategy.toml"])
                .is_err()
        );
        assert!(
            Arguments::try_parse_from([
                "affinity_validator",
                "--market-data-provider",
                "provider.toml",
                "--strategy",
                "strategy.toml"
            ])
            .is_ok()
        );
    }
}
