//! Checks that the operating mode and CPU affinity configured for the market data provider and
//! its strategies agree and fit the machine this binary runs on.
//!
//! Pass the provider's TOML file with `--market-data-provider` and every strategy's TOML file
//! with `--strategy`. The validator reads the real configuration files, so it needs the same
//! permissions as the services, but it only inspects them and never changes thread affinity.

use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::{Result, ensure};
use clap::Parser;
use tracing::{error, info};

use leyline::affinity::{Topology, validate_layouts};
use leyline::logging::init_tracing;
use leyline::types::SpeedMode;
use market_data_provider::config::MarketDataProviderConfig;
use morax::config::StrategyConfig;

#[derive(Parser)]
#[command(about = "Checks provider and strategy speed mode and CPU affinity against this machine")]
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
    let provider_config = MarketDataProviderConfig::load(&arguments.market_data_provider)?;
    let provider_mode = provider_config.speed_mode();
    let mut layouts = Vec::new();
    if let Some(affinity) = &provider_config.affinity {
        layouts.push(affinity.layout());
    }

    for path in &arguments.strategies {
        let strategy_config = StrategyConfig::load(path)?;
        if strategy_config.gnosis_client_config.is_some() {
            strategy_config.validate_for_trading()?;
        } else {
            strategy_config.validate_for_read_only_consumer()?;
        }
        let strategy_mode = strategy_config.speed_mode();
        let strategy_name = &strategy_config.strategy_name;
        let displayed_path = path.display();
        ensure!(
            strategy_mode == provider_mode,
            "speed mode mismatch: market_data_provider runs in {provider_mode} mode, but {strategy_name} ({displayed_path}) runs in {strategy_mode} mode"
        );
        if let Some(affinity) = &strategy_config.affinity {
            layouts.push(affinity.layout(strategy_name));
        }
    }

    if provider_mode == SpeedMode::LowSpeed {
        info!("all configs run in low_speed mode; no affinity layout to validate");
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
    use tempfile::tempdir;

    use super::*;
    use leyline::testing::write_secret_file;

    const DUMMY_KEY: &str = "AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA=";

    fn provider_toml(affinity: &str) -> String {
        format!(
            r#"
port = 6666
demo = true
celestia_report_interval_seconds = 10

[gnosis_client]
url = "https://phanes.example"
client_gnosis_private_key = "{DUMMY_KEY}"
phanes_gnosis_public_key = "{DUMMY_KEY}"

[celestia_client]
url = "https://phanes.example"
client_celestia_private_key = "{DUMMY_KEY}"
phanes_celestia_public_key = "{DUMMY_KEY}"
{affinity}
"#
        )
    }

    fn consumer_toml(affinity: &str) -> String {
        format!(
            r#"
strategy_name = "test_consumer"
provider_address = "127.0.0.1:6666"
http_port = 7777
demo = true
celestia_report_interval_seconds = 10

[celestia_client]
url = "https://phanes.example"
client_celestia_private_key = "{DUMMY_KEY}"
phanes_celestia_public_key = "{DUMMY_KEY}"
{affinity}

[topics.OKX]
ETH-USDC-PERP = ["TRADE"]
"#
        )
    }

    fn trading_toml(affinity: &str) -> String {
        format!(
            r#"
strategy_name = "test_trading"
provider_address = "127.0.0.1:6666"
http_port = 7778
demo = true
celestia_report_interval_seconds = 10

[gnosis_client]
url = "https://phanes.example"
client_gnosis_private_key = "{DUMMY_KEY}"
phanes_gnosis_public_key = "{DUMMY_KEY}"

[celestia_client]
url = "https://phanes.example"
client_celestia_private_key = "{DUMMY_KEY}"
phanes_celestia_public_key = "{DUMMY_KEY}"
{affinity}

[topics.OKX]
ETH-USDC-PERP = ["TRADE"]
"#
        )
    }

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

    #[test]
    fn all_low_speed_configs_pass_validation() {
        let directory = tempdir().expect("tempdir");
        let provider = directory.path().join("provider.toml");
        let strategy = directory.path().join("strategy.toml");
        write_secret_file(&provider, &provider_toml(""));
        write_secret_file(&strategy, &consumer_toml(""));
        let arguments = Arguments {
            market_data_provider: provider,
            strategies: vec![strategy],
        };
        validate(&arguments).expect("matching low_speed configs pass");
    }

    #[test]
    fn mismatched_speed_modes_and_incomplete_high_speed_trading_are_refused() {
        let directory = tempdir().expect("tempdir");
        let low_provider = directory.path().join("low_provider.toml");
        let high_provider = directory.path().join("high_provider.toml");
        let low_consumer = directory.path().join("low_consumer.toml");
        let high_consumer = directory.path().join("high_consumer.toml");
        let incomplete_trading = directory.path().join("incomplete_trading.toml");

        write_secret_file(&low_provider, &provider_toml(""));
        write_secret_file(
            &high_provider,
            &provider_toml(
                r#"
[affinity]
numa_node = 0
housekeeping = "0"

[affinity.exchange_workers]
Binance = [1]
OKX = [2]
"#,
            ),
        );
        write_secret_file(&low_consumer, &consumer_toml(""));
        write_secret_file(
            &high_consumer,
            &consumer_toml(
                r#"
[affinity]
numa_node = 0
housekeeping = "0"
poller = 3
"#,
            ),
        );
        write_secret_file(
            &incomplete_trading,
            &trading_toml(
                r#"
[affinity]
numa_node = 0
housekeeping = "0"
poller = 3
"#,
            ),
        );

        let low_vs_high = validate(&Arguments {
            market_data_provider: low_provider,
            strategies: vec![high_consumer],
        })
        .expect_err("low_speed provider with high_speed strategy must fail");
        assert!(
            low_vs_high.to_string().contains("speed mode mismatch"),
            "{low_vs_high:#}"
        );

        let high_vs_low = validate(&Arguments {
            market_data_provider: high_provider.clone(),
            strategies: vec![low_consumer],
        })
        .expect_err("high_speed provider with low_speed strategy must fail");
        assert!(
            high_vs_low.to_string().contains("speed mode mismatch"),
            "{high_vs_low:#}"
        );

        let missing_execution = validate(&Arguments {
            market_data_provider: high_provider,
            strategies: vec![incomplete_trading],
        })
        .expect_err("high_speed trading strategy without execution must fail");
        assert!(
            missing_execution.to_string().contains("execution"),
            "{missing_execution:#}"
        );
    }
}
