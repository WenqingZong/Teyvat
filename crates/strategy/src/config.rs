//! The strategy's TOML config, read once at startup; see
//! `deploy/latency_analyzer/strategy.example.toml` and `deploy/market_data_recorder/strategy.example.toml`.

use std::net::SocketAddr;
use std::num::NonZeroU64;
use std::path::Path;

use anyhow::{Context, Result, bail, ensure};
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
    /// Where exchange API keys come from for trading strategies. Read-only market data consumers
    /// omit this table so they never hold trading credentials.
    #[serde(default, rename = "gnosis_client")]
    pub gnosis_client_config: Option<GnosisClientConfig>,
    /// Where the process metrics go: this machine's Celestia key, the same as the provider's.
    #[serde(rename = "celestia_client")]
    pub celestia_client_config: CelestiaClientConfig,
    /// Optional CPU placement for the hot threads.
    pub affinity: Option<StrategyAffinity>,
}

/// The strategy's CPU placement: one NUMA node, a CPU set for every non-hot thread, Hot Core 1
/// (`poller` for market data and strategy logic) and optional Hot Core 2 (`execution` for trading
/// strategies' order entry and private streams).
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrategyAffinity {
    pub numa_node: NumaId,
    pub housekeeping: CpuSet,
    #[serde(default, deserialize_with = "deserialize_optional_core")]
    pub poller: Option<CoreId>,
    #[serde(default, deserialize_with = "deserialize_optional_core")]
    pub execution: Option<CoreId>,
}

/// `CoreId` is not serde-aware, so TOML integers are converted here.
fn deserialize_optional_core<'de, DeserializerType>(
    deserializer: DeserializerType,
) -> Result<Option<CoreId>, DeserializerType::Error>
where
    DeserializerType: Deserializer<'de>,
{
    let cpu_option = Option::<usize>::deserialize(deserializer)?;
    Ok(cpu_option.map(|cpu| CoreId { id: cpu }))
}

impl StrategyAffinity {
    /// The layout used for validation and for the affinity validator's report.
    pub fn layout(&self, service: &str) -> AffinityLayout {
        let mut hot_roles = Vec::new();
        if let Some(cpu_id) = self.poller {
            hot_roles.push(HotRole::new("poller", cpu_id));
        }
        if let Some(cpu_id) = self.execution {
            hot_roles.push(HotRole::new("execution", cpu_id));
        }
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
        if let Some(gnosis_client_config) = &config.gnosis_client_config {
            gnosis_client_config.validate()?;
        }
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

    /// Ensures a read-only market data consumer carries neither trading key credentials nor an
    /// execution hot-core assignment.
    pub fn validate_for_read_only_consumer(&self) -> Result<()> {
        ensure!(
            self.gnosis_client_config.is_none(),
            "{} is a read-only market data consumer and must not configure [gnosis_client]",
            self.strategy_name
        );
        ensure!(
            self.execution_cpu().is_none(),
            "{} is a read-only market data consumer and must not configure affinity.execution",
            self.strategy_name
        );
        Ok(())
    }

    /// Ensures a trading strategy carries `[gnosis_client]` credentials to claim exchange keys.
    // AI TODO: 既然require有一个gnosis client, 那么返回值就不应该用Result包裹了, 应该直接返回&GnosisClientConfig
    // 如果没有的话, 就说明config文件写错了, 应该panic掉
    pub fn require_gnosis_client(&self) -> Result<&GnosisClientConfig> {
        self.gnosis_client_config.as_ref().with_context(|| {
            format!(
                "trading strategy {} requires [gnosis_client] in its config",
                self.strategy_name
            )
        })
    }

    /// Validates the configured affinity against this host and confines all existing threads to
    /// its housekeeping set. Once the background runtime has been created, the caller narrows the
    /// hot threads to [`StrategyConfig::poller_cpu`] and [`StrategyConfig::execution_cpu`].
    // AI TODO: 如果这个方法只检查并应用housekeeping affinity的话, 就不应该叫apply affinity, 太有迷惑性了, 应该叫
    // validate and apply housekeeping affinity
    pub fn apply_affinity(&self) -> Result<()> {
        let Some(affinity) = &self.affinity else {
            return Ok(());
        };
        let topology = Topology::host()?;
        validate_layout(&topology, &affinity.layout(&self.strategy_name))?;
        apply_housekeeping(&affinity.housekeeping)
    }

    /// The CPU for Hot Core 1 (the ring-polling strategy thread), when the config pins it.
    pub fn poller_cpu(&self) -> Option<CoreId> {
        self.affinity.as_ref().and_then(|affinity| affinity.poller)
    }

    /// The CPU for Hot Core 2 (the execution gateway thread), when the config pins it.
    pub fn execution_cpu(&self) -> Option<CoreId> {
        self.affinity
            .as_ref()
            .and_then(|affinity| affinity.execution)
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

    const MINIMAL_CONSUMER_CONFIG: &str = r#"
strategy_name = "test_consumer"
provider_address = "127.0.0.1:6666"
http_port = 7777
demo = true
celestia_report_interval_seconds = 10

[celestia_client]
url = "https://phanes.example"
client_celestia_private_key = "AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA="
phanes_celestia_public_key = "AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA="

[topics.OKX]
ETH-USDC-PERP = ["TRADE"]
"#;

    const MINIMAL_TRADING_CONFIG: &str = r#"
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
    fn config_reads_every_field_and_enforces_role_constraints() {
        let trading = load(MINIMAL_TRADING_CONFIG).expect("the trading config is valid");
        assert_eq!("test_strategy", trading.strategy_name);
        assert_eq!(
            "127.0.0.1:6666"
                .parse::<SocketAddr>()
                .expect("the address is valid"),
            trading.provider_address
        );
        assert_eq!(7777, trading.http_port);
        assert!(trading.demo);
        assert_eq!(10, trading.celestia_report_interval_seconds.get());
        let gnosis = trading
            .require_gnosis_client()
            .expect("trading config has gnosis_client");
        assert_eq!(
            "https://phanes.example/"
                .parse::<Url>()
                .expect("the URL is valid"),
            gnosis.url
        );
        assert!(trading.validate_for_read_only_consumer().is_err());

        let consumer = load(MINIMAL_CONSUMER_CONFIG).expect("the consumer config is valid");
        consumer
            .validate_for_read_only_consumer()
            .expect("consumer config has neither gnosis_client nor execution core");
        assert!(consumer.require_gnosis_client().is_err());

        let okx_ether_perpetual_trade = test_topic(
            test_instrument(
                Exchange::Okx,
                Currency::Eth,
                Currency::Usdc,
                UnderlyingType::Perpetual,
            ),
            MarketDataType::Trade,
        );
        assert_eq!(HashSet::from([okx_ether_perpetual_trade]), trading.topics.0);
    }

    /// Topics print one per line, sorted by name, whatever order the file and the set hold them in.
    #[test]
    fn debug_output_lists_topics_sorted_one_per_line() {
        let config = load(&format!(
            "{MINIMAL_TRADING_CONFIG}ETH-USDC-SPOT = [\"TRADE\", \"BBO\"]\n\n[topics.Binance]\nBTC-USDT-PERP = [\"BBO\"]\n"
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
    gnosis_client_config: Some(
        GnosisClientConfig {
            url: https://phanes.example/,
            client_gnosis_private_key: SecretBox<[u8; 32]>([REDACTED]),
            phanes_gnosis_public_key: SecretBox<[u8; 32]>([REDACTED]),
        },
    ),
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
    fn affinity_is_parsed_with_pinned_poller_and_execution_cores() {
        let config = load(&format!(
            "{MINIMAL_TRADING_CONFIG}\n[affinity]\nnuma_node = 9999\nhousekeeping = \"4-5,12-13\"\npoller = 1\nexecution = 2\n"
        ))
        .expect("the affinity config is valid");
        assert_eq!(Some(1), config.poller_cpu().map(|cpu| cpu.id));
        assert_eq!(Some(2), config.execution_cpu().map(|cpu| cpu.id));
        config
            .apply_affinity()
            .expect_err("non-existent NUMA node is refused before moving any thread");
        let affinity = config.affinity.expect("the affinity table is parsed");
        assert_eq!(9999, affinity.numa_node);
        assert_eq!("4-5,12-13", affinity.housekeeping.to_string());
        let layout = affinity.layout("test_strategy");
        assert_eq!(2, layout.hot_roles.len());
        assert_eq!("poller", layout.hot_roles[0].name);
        assert_eq!(1, layout.hot_roles[0].cpu.id);
        assert_eq!("execution", layout.hot_roles[1].name);
        assert_eq!(2, layout.hot_roles[1].cpu.id);

        let consumer_with_execution = load(&format!(
            "{MINIMAL_CONSUMER_CONFIG}\n[affinity]\nnuma_node = 0\nhousekeeping = \"4-5,12-13\"\npoller = 1\nexecution = 2\n"
        ))
        .expect("TOML parses");
        assert!(
            consumer_with_execution
                .validate_for_read_only_consumer()
                .is_err()
        );
        let unpinned = load(MINIMAL_CONSUMER_CONFIG).expect("unpinned config parses");
        unpinned
            .apply_affinity()
            .expect("no affinity table is a no-op");
    }

    #[test]
    fn unknown_field_is_refused() {
        assert!(load(&format!("unknown = 1\n{MINIMAL_TRADING_CONFIG}")).is_err());
    }

    #[test]
    fn zero_celestia_report_interval_is_refused() {
        let zero_interval = MINIMAL_TRADING_CONFIG.replace(
            "celestia_report_interval_seconds = 10",
            "celestia_report_interval_seconds = 0",
        );
        assert!(load(&zero_interval).is_err());
    }

    #[test]
    fn misspelled_instrument_is_refused() {
        let misspelled = MINIMAL_TRADING_CONFIG.replace("ETH-USDC-PERP", "ETH-USDC-PERPETUAL");
        let error = load(&misspelled).expect_err("an unknown underlying type is refused");
        assert!(error.to_string().contains("PERPETUAL"), "{error}");
    }

    #[test]
    fn spot_mark_price_is_refused() {
        let spot_mark_price = MINIMAL_TRADING_CONFIG.replace(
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
        let without_topics = MINIMAL_TRADING_CONFIG.replace("ETH-USDC-PERP = [\"TRADE\"]", "");
        let error = load(&without_topics).expect_err("no topics is refused");
        assert!(error.to_string().contains("no topics"), "{error}");
    }

    #[test]
    fn zero_http_port_is_refused() {
        let zero_port = MINIMAL_TRADING_CONFIG.replace("http_port = 7777", "http_port = 0");
        let error = load(&zero_port).expect_err("port zero is refused");
        assert_eq!("http_port must not be zero", error.to_string());
    }
}
