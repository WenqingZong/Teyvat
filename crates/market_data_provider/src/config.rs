//! The provider's TOML config, read once at startup; see `deploy/market_data_provider/market_data_provider.example.toml`.

use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::path::Path;

use anyhow::Result;
use serde::{Deserialize, Deserializer};
use tracing::info;

use layline::affinity::{
    AffinityLayout, CoreId, CpuSet, HotRole, NumaId, Topology, apply_housekeeping, validate_layout,
};
use layline::bark::BarkConfig;
use layline::celestia::client::CelestiaClientConfig;
use layline::gnosis::client::GnosisClientConfig;
use layline::secrets::read_secret_toml;
use layline::types::Exchange;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDataProviderConfig {
    /// The HTTP API listens on `127.0.0.1:port`.
    pub port: u16,
    /// Serve the venues' demo-trading data; every subscription request must ask for the same environment.
    pub demo: bool,
    /// How often the process reports itself to Phanes: it logs and sends its own CPU, memory,
    /// threads and TCP traffic.
    pub celestia_report_interval_seconds: NonZeroU64,
    #[serde(rename = "gnosis_client")]
    pub(crate) gnosis_client_config: GnosisClientConfig,
    /// Where the process metrics go: this machine's Celestia key, shared with its strategies.
    #[serde(rename = "celestia_client")]
    pub celestia_client_config: CelestiaClientConfig,
    /// Required by release builds only; debug builds log alerts instead.
    pub(crate) bark: Option<BarkConfig>,
    /// Optional CPU placement for the worker threads; only bare-metal hosts use it.
    pub affinity: Option<ProviderAffinity>,
}

/// The provider's CPU placement: one NUMA node, the CPUs for every thread that is not a pinned
/// worker, and the CPU list of each exchange's pinned worker shards.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderAffinity {
    pub numa_node: NumaId,
    pub housekeeping: CpuSet,
    #[serde(default, deserialize_with = "deserialize_exchange_workers")]
    pub exchange_workers: BTreeMap<Exchange, Vec<CoreId>>,
}

/// The worker partition divides an exchange's market data into at most three hot groups:
/// BBO, trades/order books, and prices/klines. More CPUs would have no topics to serve.
pub(crate) const MAX_WORKERS_PER_EXCHANGE: usize = 3;

#[derive(Deserialize)]
#[serde(untagged)]
enum WorkerCpus {
    One(usize),
    Many(Vec<usize>),
}

/// `CoreId` is not serde-aware, so TOML integers are converted here.
fn deserialize_exchange_workers<'de, DeserializerType>(
    deserializer: DeserializerType,
) -> Result<BTreeMap<Exchange, Vec<CoreId>>, DeserializerType::Error>
where
    DeserializerType: Deserializer<'de>,
{
    let workers = BTreeMap::<Exchange, WorkerCpus>::deserialize(deserializer)?;
    let mut converted = BTreeMap::new();
    for (exchange, worker_cpus) in workers {
        let cpus = match worker_cpus {
            WorkerCpus::One(cpu) => vec![cpu],
            WorkerCpus::Many(cpus) => cpus,
        };
        if cpus.is_empty() {
            return Err(serde::de::Error::custom(format!(
                "{exchange} has no worker CPUs"
            )));
        }
        if cpus.len() > MAX_WORKERS_PER_EXCHANGE {
            return Err(serde::de::Error::custom(format!(
                "{exchange} lists {count} workers; at most {MAX_WORKERS_PER_EXCHANGE} are supported",
                count = cpus.len()
            )));
        }
        converted.insert(exchange, cpus.into_iter().map(|id| CoreId { id }).collect());
    }
    Ok(converted)
}

impl ProviderAffinity {
    /// The layout used for validation and for the affinity validator's report.
    pub fn layout(&self) -> AffinityLayout {
        let hot_roles = self
            .exchange_workers
            .iter()
            .flat_map(|(exchange, cpus)| {
                let multiple = cpus.len() > 1;
                cpus.iter().enumerate().map(move |(index, cpu)| {
                    let name = if multiple {
                        format!("{exchange} worker {index}")
                    } else {
                        format!("{exchange} worker")
                    };
                    HotRole::new(&name, *cpu)
                })
            })
            .collect();
        AffinityLayout::new(
            "market_data_provider",
            self.numa_node,
            self.housekeeping.clone(),
            hot_roles,
        )
    }
}

impl MarketDataProviderConfig {
    /// The keys are decoded while parsing, so a bad one refuses to start here; `server::serve`
    /// refuses a release build without `[bark]`. The file must be chmod 600, since it holds the
    /// Gnosis private key and the Bark credentials.
    pub fn load(path: &Path) -> Result<Self> {
        let config: Self = read_secret_toml(path)?;
        config.gnosis_client_config.validate()?;
        config.celestia_client_config.validate()?;
        // The keys and the Bark credentials are `secrecy` types, which `Debug` redacts.
        let path = path.display();
        info!("loaded {path}: {config:#?}");
        Ok(config)
    }

    /// Validates the configured affinity against this host and confines all existing threads to
    /// its housekeeping set. Threads created later inherit that set; the exchange workers narrow
    /// themselves to their pinned CPU.
    pub fn apply_affinity(&self) -> Result<()> {
        let Some(affinity) = &self.affinity else {
            return Ok(());
        };
        let topology = Topology::host()?;
        validate_layout(&topology, &affinity.layout())?;
        apply_housekeeping(&affinity.housekeeping)
    }
}

#[cfg(test)]
mod tests {
    use std::fs::{Permissions, set_permissions};
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;

    use tempfile::{TempDir, tempdir};

    use super::*;
    use layline::testing::write_secret_file;

    const WORLD_READABLE_MODE: u32 = 0o644;
    /// Any 32 bytes, base64-encoded, make a valid X25519 key for parsing.
    const DUMMY_KEY: &str = "AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA=";

    struct ConfigFixture {
        directory: TempDir,
    }

    impl ConfigFixture {
        fn new() -> Self {
            Self {
                directory: tempdir().expect("temp dir creation is expected to not fail"),
            }
        }

        fn path(&self, name: &str) -> PathBuf {
            self.directory.path().join(name)
        }

        fn write_secret(&self, name: &str, contents: &str) -> PathBuf {
            let path = self.path(name);
            write_secret_file(&path, contents);
            path
        }

        fn valid_text(&self) -> String {
            format!(
                "port = 6666\ndemo = false\ncelestia_report_interval_seconds = 10\n\n[gnosis_client]\nurl = \"https://phanes.example\"\nclient_gnosis_private_key = \"{DUMMY_KEY}\"\nphanes_gnosis_public_key = \"{DUMMY_KEY}\"\n\n[celestia_client]\nurl = \"https://phanes.example\"\nclient_celestia_private_key = \"{DUMMY_KEY}\"\nphanes_celestia_public_key = \"{DUMMY_KEY}\"\n"
            )
        }

        fn load(&self, text: &str) -> Result<MarketDataProviderConfig> {
            MarketDataProviderConfig::load(&self.write_secret("market_data_provider.toml", text))
        }
    }

    /// Each URL prints on one line; every key and Bark credential prints as `[REDACTED]`.
    #[test]
    fn debug_output_shows_urls_on_one_line_and_redacts_secrets() {
        const BARK_DEVICE_KEY: &str = "龙族科技";
        const BARK_ENCRYPTION_KEY: &str = "望月者计划";
        let fixture = ConfigFixture::new();
        let valid_text = fixture.valid_text();
        let text = format!(
            "{valid_text}\n[bark]\ndevice_key = \"{BARK_DEVICE_KEY}\"\nencryption_key = \"{BARK_ENCRYPTION_KEY}\"\n"
        );
        let config = fixture.load(&text).expect("the config is valid");
        let expected = r#"MarketDataProviderConfig {
    port: 6666,
    demo: false,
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
    bark: Some(
        BarkConfig {
            server: https://api.day.app/,
            device_key: SecretBox<str>([REDACTED]),
            encryption_key: SecretBox<str>([REDACTED]),
        },
    ),
    affinity: None,
}"#;
        assert_eq!(expected, format!("{config:#?}"));
    }

    #[test]
    fn missing_phanes_or_unknown_field_is_refused() {
        let fixture = ConfigFixture::new();
        assert!(fixture.load("port = 6666\n").is_err());
        let unknown_field = format!("unknown = 1\n{}", fixture.valid_text());
        assert!(fixture.load(&unknown_field).is_err());
    }

    #[test]
    fn zero_celestia_report_interval_is_refused() {
        let fixture = ConfigFixture::new();
        let text = fixture.valid_text().replace(
            "celestia_report_interval_seconds = 10",
            "celestia_report_interval_seconds = 0",
        );
        assert!(fixture.load(&text).is_err());
    }

    #[test]
    fn invalid_phanes_key_is_refused() {
        let fixture = ConfigFixture::new();
        let text = fixture.valid_text().replace(
            &format!("phanes_gnosis_public_key = \"{DUMMY_KEY}\""),
            "phanes_gnosis_public_key = \"short\"",
        );
        assert!(fixture.load(&text).is_err());
    }

    #[test]
    fn affinity_is_parsed_with_typed_exchange_roles() {
        let fixture = ConfigFixture::new();
        let text = format!(
            "{}\n[affinity]\nnuma_node = 0\nhousekeeping = \"2-3,10-11\"\n\n[affinity.exchange_workers]\nBinance = 0\n",
            fixture.valid_text()
        );
        let config = fixture.load(&text).expect("the affinity config is valid");
        let affinity = config.affinity.expect("the affinity table is parsed");
        assert_eq!(0, affinity.numa_node);
        assert_eq!("2-3,10-11", affinity.housekeeping.to_string());
        assert_eq!(
            Some(0),
            affinity
                .exchange_workers
                .get(&Exchange::Binance)
                .and_then(|cpus| cpus.first())
                .map(|cpu| cpu.id)
        );
        let layout = affinity.layout();
        assert_eq!(1, layout.hot_roles.len());
        assert_eq!("Binance worker", layout.hot_roles[0].name);
        assert_eq!(0, layout.hot_roles[0].cpu.id);
        assert!(
            fixture
                .load(&format!(
                    "{}\n[affinity]\nnuma_node = 0\nhousekeeping = \"0\"\nunknown = 1\n",
                    fixture.valid_text()
                ))
                .is_err()
        );
    }

    #[test]
    fn affinity_accepts_multiple_worker_cpus() {
        let fixture = ConfigFixture::new();
        let text = format!(
            "{}\n[affinity]\nnuma_node = 0\nhousekeeping = \"4-5\"\n\n[affinity.exchange_workers]\nBinance = [0, 1, 2]\n",
            fixture.valid_text()
        );
        let config = fixture.load(&text).expect("the affinity config is valid");
        let affinity = config.affinity.expect("the affinity table is parsed");
        let layout = affinity.layout();
        assert_eq!(3, layout.hot_roles.len());
        assert_eq!("Binance worker 0", layout.hot_roles[0].name);
        assert_eq!(2, layout.hot_roles[2].cpu.id);
    }

    #[test]
    fn world_readable_config_is_refused() {
        let fixture = ConfigFixture::new();
        let path = fixture.write_secret("market_data_provider.toml", &fixture.valid_text());
        set_permissions(&path, Permissions::from_mode(WORLD_READABLE_MODE))
            .expect("setting permissions is expected to not fail");
        let error = MarketDataProviderConfig::load(&path)
            .expect_err("a world-readable config is expected to be refused");
        assert!(error.to_string().contains("chmod 600"), "{error}");
    }

    #[test]
    fn missing_config_is_refused() {
        let fixture = ConfigFixture::new();
        assert!(MarketDataProviderConfig::load(&fixture.path("absent.toml")).is_err());
    }
}
