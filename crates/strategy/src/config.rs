//! The strategy's TOML config, read once at startup; see
//! `deploy/latency_analyzer/strategy.example.toml` and `deploy/market_data_recorder/strategy.example.toml`.

use std::net::SocketAddr;
use std::num::NonZeroU64;
use std::path::Path;

use anyhow::{Result, bail, ensure};
use serde::Deserialize;
use tracing::info;

use layline::celestia::client::CelestiaClientConfig;
use layline::provider_api::SortedTopics;
use layline::secrets::read_secret_toml;
use layline::types::{MarketDataType, StrategyName, UnderlyingType};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrategyConfig {
    pub strategy_name: StrategyName,
    /// Where the market data provider's HTTP API listens.
    pub provider_address: SocketAddr,
    /// Trade on the venues' demo accounts instead of live ones, on their demo market data; the
    /// provider refuses a strategy whose `demo` differs from its own.
    pub demo: bool,
    /// Exchange, then instrument, then market data types, as in the provider's HTTP API.
    pub topics: SortedTopics,
    /// How often the strategy reports to Phanes Celestia: it logs and sends its own CPU, memory,
    /// threads and TCP traffic. A strategy may use the same interval for its own periodic work,
    /// as the latency analyzer does for its window.
    pub celestia_report_interval_seconds: NonZeroU64,
    /// Where the process metrics go: this machine's Celestia key, the same as the provider's.
    #[serde(rename = "celestia_client")]
    pub celestia_client_config: CelestiaClientConfig,
}

impl StrategyConfig {
    /// The file must be chmod 600, like every service config.
    pub fn load(path: &Path) -> Result<Self> {
        let config: Self = read_secret_toml(path)?;
        config.celestia_client_config.validate()?;
        ensure!(
            !config.topics.is_empty(),
            "{} subscribes to no topics",
            path.display()
        );
        // Only derivatives have a mark price; a spot instrument's index price comes from its
        // perpetual, so `Spot + MarkPrice` has no stream to subscribe to.
        if let Some(topic) = config.topics.iter().find(|topic| {
            topic.instrument.underlying_type == UnderlyingType::Spot
                && topic.market_data_type == MarketDataType::MarkPrice
        }) {
            bail!("{topic} is invalid: spot has no mark price");
        }
        let path = path.display();
        info!("loaded {path}: {config:#?}");
        Ok(config)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use tempfile::tempdir;

    use super::*;
    use layline::testing::{test_instrument, test_topic, write_secret_file};
    use layline::types::{Currency, Exchange, MarketDataType, UnderlyingType};

    const MINIMAL_CONFIG: &str = r#"
strategy_name = "test_strategy"
provider_address = "127.0.0.1:6666"
demo = true
celestia_report_interval_seconds = 10

[celestia_client]
url = "https://phanes.example"
client_celestia_private_key = "AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA="
phanes_celestia_public_key = "AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA="

[topics.OKX]
ETH-USDC-PERP = ["TRADE"]
"#;

    fn load(toml_content: &str) -> Result<StrategyConfig> {
        let directory = tempdir().expect("temp dir creation is expected to not fail");
        let path = directory.path().join("strategy.toml");
        write_secret_file(&path, toml_content);
        StrategyConfig::load(&path)
    }

    #[test]
    fn config_reads_every_field() {
        let config = load(MINIMAL_CONFIG).expect("the config is valid");
        assert_eq!("test_strategy", config.strategy_name);
        assert_eq!(
            "127.0.0.1:6666"
                .parse::<SocketAddr>()
                .expect("the address is valid"),
            config.provider_address
        );
        assert!(config.demo);
        assert_eq!(10, config.celestia_report_interval_seconds.get());
        let okx_ether_perpetual_trade = test_topic(
            test_instrument(
                Exchange::Okx,
                Currency::Eth,
                Currency::Usdc,
                UnderlyingType::Perpetual,
            ),
            MarketDataType::Trade,
        );
        assert_eq!(HashSet::from([okx_ether_perpetual_trade]), config.topics.0);
    }

    /// Topics print one per line, sorted by name, whatever order the file and the set hold them in.
    #[test]
    fn debug_output_lists_topics_sorted_one_per_line() {
        let config = load(&format!(
            "{MINIMAL_CONFIG}ETH-USDC-SPOT = [\"TRADE\", \"BBO\"]\n\n[topics.Binance]\nBTC-USDT-PERP = [\"BBO\"]\n"
        ))
        .expect("the config is valid");
        let expected = r#"StrategyConfig {
    strategy_name: "test_strategy",
    provider_address: 127.0.0.1:6666,
    demo: true,
    topics: [
        Binance/BTC-USDT-PERP/BBO,
        OKX/ETH-USDC-PERP/TRADE,
        OKX/ETH-USDC-SPOT/BBO,
        OKX/ETH-USDC-SPOT/TRADE,
    ],
    celestia_report_interval_seconds: 10,
    celestia_client_config: CelestiaClientConfig {
        url: https://phanes.example/,
        client_celestia_private_key: SecretBox<[u8; 32]>([REDACTED]),
        phanes_celestia_public_key: SecretBox<[u8; 32]>([REDACTED]),
    },
}"#;
        assert_eq!(expected, format!("{config:#?}"));
    }

    #[test]
    fn unknown_field_is_refused() {
        assert!(load(&format!("unknown = 1\n{MINIMAL_CONFIG}")).is_err());
    }

    #[test]
    fn zero_celestia_report_interval_is_refused() {
        let zero_interval = MINIMAL_CONFIG.replace(
            "celestia_report_interval_seconds = 10",
            "celestia_report_interval_seconds = 0",
        );
        assert!(load(&zero_interval).is_err());
    }

    #[test]
    fn misspelled_instrument_is_refused() {
        let misspelled = MINIMAL_CONFIG.replace("ETH-USDC-PERP", "ETH-USDC-PERPETUAL");
        let error = load(&misspelled).expect_err("an unknown underlying type is refused");
        assert!(error.to_string().contains("PERPETUAL"), "{error}");
    }

    #[test]
    fn spot_mark_price_is_refused() {
        let spot_mark_price = MINIMAL_CONFIG.replace(
            "ETH-USDC-PERP = [\"TRADE\"]",
            "ETH-USDC-SPOT = [\"MARK_PRICE\"]",
        );
        let error = load(&spot_mark_price).expect_err("spot has no mark price");
        assert!(
            error.to_string().contains("spot has no mark price"),
            "{error}"
        );
    }

    #[test]
    fn config_without_topics_is_refused() {
        let without_topics = MINIMAL_CONFIG.replace("ETH-USDC-PERP = [\"TRADE\"]", "");
        let error = load(&without_topics).expect_err("no topics is refused");
        assert!(error.to_string().contains("no topics"), "{error}");
    }
}
