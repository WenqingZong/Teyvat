//! The strategy's TOML config, read once at startup; see
//! `deploy/latency_analyzer/strategy.example.toml` and `deploy/market_data_recorder/strategy.example.toml`.

use std::net::SocketAddr;
use std::num::NonZeroU64;
use std::path::Path;

use anyhow::{Result, bail, ensure};
use serde::{Deserialize, Deserializer};
use tracing::info;

use layline::affinity::{
    AffinityLayout, CoreId, CpuSet, HotRole, NumaId, Topology, apply_housekeeping, validate_layout,
};
use layline::celestia::client::CelestiaClientConfig;
use layline::gnosis::client::GnosisClientConfig;
use layline::provider_api::SortedTopics;
use layline::secrets::read_secret_toml;
use layline::types::{MarketDataType, StrategyName, UnderlyingType};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrategyConfig {
    pub strategy_name: StrategyName,
    /// Where the market data provider's HTTP API listens.
    pub provider_address: SocketAddr,
    /// The strategy's own control HTTP API listens on `127.0.0.1:http_port`.
    pub http_port: u16,
    /// Trade on the venues' demo accounts instead of live ones, on their demo market data; the
    /// provider refuses a strategy whose `demo` differs from its own.
    pub demo: bool,
    /// Exchange, then instrument, then market data types, as in the provider's HTTP API.
    pub topics: SortedTopics,
    /// How often the strategy reports to Phanes Celestia: it logs and sends its own CPU, memory,
    /// threads and TCP traffic. A strategy may use the same interval for its own periodic work,
    /// as the latency analyzer does for its window.
    pub celestia_report_interval_seconds: NonZeroU64,
    /// Where exchange API keys come from: this machine's Gnosis key, the same as the provider's.
    #[serde(rename = "gnosis_client")]
    pub gnosis_client_config: GnosisClientConfig,
    /// Where the process metrics go: this machine's Celestia key, the same as the provider's.
    #[serde(rename = "celestia_client")]
    pub celestia_client_config: CelestiaClientConfig,
    /// Optional CPU placement for the ring-polling thread; only bare-metal hosts use it.
    pub affinity: Option<StrategyAffinity>,
}

/// The strategy's CPU placement: one NUMA node, a CPU set for every non-hot thread, and the CPU
/// the ring-polling main thread owns.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrategyAffinity {
    pub numa_node: NumaId,
    pub housekeeping: CpuSet,
    #[serde(default, deserialize_with = "deserialize_poller")]
    pub poller: Option<CoreId>,
}

/// `CoreId` is not serde-aware, so TOML integers are converted here.
fn deserialize_poller<'de, DeserializerType>(
    deserializer: DeserializerType,
) -> Result<Option<CoreId>, DeserializerType::Error>
where
    DeserializerType: Deserializer<'de>,
{
    let poller = Option::<usize>::deserialize(deserializer)?;
    Ok(poller.map(|cpu| CoreId { id: cpu }))
}

impl StrategyAffinity {
    /// The layout used for validation and for the affinity validator's report.
    pub fn layout(&self, service: &str) -> AffinityLayout {
        let hot_roles = self
            .poller
            .map(|cpu| vec![HotRole::new("poller", cpu)])
            .unwrap_or_default();
        AffinityLayout::new(
            service,
            self.numa_node,
            self.housekeeping.clone(),
            hot_roles,
        )
    }
}

impl StrategyConfig {
    /// The file must be chmod 600, like every service config.
    pub fn load(path: &Path) -> Result<Self> {
        let config: Self = read_secret_toml(path)?;
        config.gnosis_client_config.validate()?;
        config.celestia_client_config.validate()?;
        ensure!(config.http_port != 0, "http_port must not be zero");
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

    /// Validates the configured affinity against this host and confines all existing threads to
    /// its housekeeping set. Once the background runtime has been created, the caller narrows the
    /// main thread to [`StrategyConfig::poller_cpu`].
    pub fn apply_affinity(&self) -> Result<()> {
        let Some(affinity) = &self.affinity else {
            return Ok(());
        };
        let topology = Topology::host()?;
        validate_layout(&topology, &affinity.layout(&self.strategy_name))?;
        apply_housekeeping(&affinity.housekeeping)
    }

    /// The CPU for the ring-polling main thread, when the config pins it.
    pub fn poller_cpu(&self) -> Option<CoreId> {
        self.affinity.as_ref().and_then(|affinity| affinity.poller)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use tempfile::tempdir;
    use url::Url;

    use super::*;
    use layline::testing::{test_instrument, test_topic, write_secret_file};
    use layline::types::{Currency, Exchange, MarketDataType, UnderlyingType};

    const MINIMAL_CONFIG: &str = r#"
strategy_name = "test_strategy"
provider_address = "127.0.0.1:6666"
http_port = 7777
demo = true
celestia_report_interval_seconds = 10

[gnosis_client]
url = "https://phanes.example"
client_gnosis_private_key = "AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA="
phanes_gnosis_public_key = "AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA="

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
        assert_eq!(7777, config.http_port);
        assert!(config.demo);
        assert_eq!(10, config.celestia_report_interval_seconds.get());
        assert_eq!(
            "https://phanes.example/"
                .parse::<Url>()
                .expect("the URL is valid"),
            config.gnosis_client_config.url
        );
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
    http_port: 7777,
    demo: true,
    topics: [
        Binance/BTC-USDT-PERP/BBO,
        OKX/ETH-USDC-PERP/TRADE,
        OKX/ETH-USDC-SPOT/BBO,
        OKX/ETH-USDC-SPOT/TRADE,
    ],
    celestia_report_interval_seconds: 10,
    gnosis_client_config: GnosisClientConfig {
        url: https://phanes.example/,
        client_gnosis_private_key: SecretBox<[u8; 32]>([REDACTED]),
        phanes_gnosis_public_key: SecretBox<[u8; 32]>([REDACTED]),
    },
    celestia_client_config: CelestiaClientConfig {
        url: https://phanes.example/,
        client_celestia_private_key: SecretBox<[u8; 32]>([REDACTED]),
        phanes_celestia_public_key: SecretBox<[u8; 32]>([REDACTED]),
    },
    affinity: None,
}"#;
        assert_eq!(expected, format!("{config:#?}"));
    }

    #[test]
    fn affinity_is_parsed_with_a_pinned_poller() {
        let config = load(&format!(
            "{MINIMAL_CONFIG}\n[affinity]\nnuma_node = 0\nhousekeeping = \"2-3,10-11\"\npoller = 1\n"
        ))
        .expect("the affinity config is valid");
        assert_eq!(Some(1), config.poller_cpu().map(|cpu| cpu.id));
        let affinity = config.affinity.expect("the affinity table is parsed");
        assert_eq!(0, affinity.numa_node);
        assert_eq!("2-3,10-11", affinity.housekeeping.to_string());
        let layout = affinity.layout("test_strategy");
        assert_eq!(1, layout.hot_roles.len());
        assert_eq!("poller", layout.hot_roles[0].name);
        assert_eq!(1, layout.hot_roles[0].cpu.id);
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

    #[test]
    fn zero_http_port_is_refused() {
        let zero_port = MINIMAL_CONFIG.replace("http_port = 7777", "http_port = 0");
        let error = load(&zero_port).expect_err("port zero is refused");
        assert_eq!("http_port must not be zero", error.to_string());
    }
}
