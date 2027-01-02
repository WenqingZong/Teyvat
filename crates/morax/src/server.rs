//! The strategy's local control API: `/info` and `/connected_apis`.

use std::net::{Ipv4Addr, SocketAddr};

use anyhow::{Context, Result};
use axum::extract::State;
use axum::routing::get;
use axum::{Json, Router, serve as serve_http};
use serde::Serialize;
use serde_json::Value;
use tokio::net::TcpListener;
use tokio::runtime::Handle;
use tracing::{error, info};

use leyline::build::{GIT_COMMIT_HASH, build_profile};
use leyline::provider_api::{CONNECTED_APIS_PATH, ConnectedApis, INFO_PATH};
use leyline::time::server_time;
use leyline::types::{SpeedMode, StrategyName};
use leyline::utils::json_response;

#[derive(Clone)]
struct ServerState {
    strategy_name: StrategyName,
    demo: bool,
    speed_mode: SpeedMode,
    connected_apis: ConnectedApis,
}

#[derive(Serialize)]
struct StrategyInfo {
    git_commit_hash: &'static str,
    strategy_name: StrategyName,
    demo: bool,
    speed_mode: SpeedMode,
    server_time: String,
    version: &'static str,
    /// `release` or `debug`.
    build: &'static str,
}

/// Binds the control API on loopback and serves it on `runtime`; fails if the port is taken.
pub fn spawn(
    runtime: &Handle,
    strategy_name: StrategyName,
    demo: bool,
    speed_mode: SpeedMode,
    http_port: u16,
    connected_apis: ConnectedApis,
) -> Result<()> {
    let address = SocketAddr::from((Ipv4Addr::LOCALHOST, http_port));
    let listener = runtime
        .block_on(TcpListener::bind(address))
        .with_context(|| format!("failed to bind the strategy HTTP API on {address}"))?;
    let local_address = listener
        .local_addr()
        .context("failed to read the strategy HTTP API address")?;
    let state = ServerState {
        strategy_name,
        demo,
        speed_mode,
        connected_apis,
    };
    info!("strategy HTTP API listening on http://{local_address}");
    runtime.spawn(async move {
        if let Err(error) = serve(listener, state).await {
            error!("strategy HTTP API stopped: {error:#}");
        }
    });
    Ok(())
}

async fn serve(listener: TcpListener, state: ServerState) -> Result<()> {
    let router = Router::new()
        .route(INFO_PATH, get(info))
        .route(CONNECTED_APIS_PATH, get(connected_apis))
        .with_state(state);
    serve_http(listener, router)
        .await
        .context("strategy HTTP API failed")
}

async fn info(State(state): State<ServerState>) -> Json<Value> {
    json_response(StrategyInfo {
        git_commit_hash: GIT_COMMIT_HASH,
        strategy_name: state.strategy_name,
        demo: state.demo,
        speed_mode: state.speed_mode,
        server_time: server_time(),
        version: env!("CARGO_PKG_VERSION"),
        build: build_profile(),
    })
}

async fn connected_apis(State(state): State<ServerState>) -> Json<Value> {
    json_response(state.connected_apis)
}

#[cfg(test)]
mod tests {
    use reqwest::Client;
    use serde_json::{Value, json};

    use super::*;
    use leyline::types::{ConnectedApi, Exchange};

    static TEST_APIS: &[ConnectedApi] = &[ConnectedApi {
        description: "test API",
        api: "wss://example",
        doc: "https://example/docs",
    }];

    /// The raw response must equal the canonical serialization of its value, which sorts every
    /// object's keys alphabetically.
    fn assert_sorted_json_keys(raw_body: &str, value: &Value) {
        assert_eq!(
            serde_json::to_string(value).expect("a JSON value is expected to serialize"),
            raw_body,
            "response keys are expected to be sorted"
        );
    }

    #[tokio::test]
    async fn serves_info_and_connected_apis() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("the test can bind a loopback port");
        let address = listener
            .local_addr()
            .expect("the bound listener has an address");
        let task = tokio::spawn(serve(
            listener,
            ServerState {
                strategy_name: "test_strategy".to_owned(),
                demo: true,
                speed_mode: SpeedMode::LowSpeed,
                connected_apis: ConnectedApis::from([(Exchange::Binance, TEST_APIS)]),
            },
        ));
        let client = Client::builder()
            .no_proxy()
            .build()
            .expect("the test client builds");

        let raw_info = client
            .get(format!("http://{address}{INFO_PATH}"))
            .send()
            .await
            .expect("the server answers")
            .text()
            .await
            .expect("the info response is text");
        let info: Value = serde_json::from_str(&raw_info).expect("the info response is JSON");
        assert_sorted_json_keys(&raw_info, &info);
        assert_eq!(Some(GIT_COMMIT_HASH), info["git_commit_hash"].as_str());
        assert_eq!(json!("test_strategy"), info["strategy_name"]);
        assert_eq!(json!(true), info["demo"]);
        assert_eq!(json!("low_speed"), info["speed_mode"]);
        assert_eq!(json!(env!("CARGO_PKG_VERSION")), info["version"]);
        assert_eq!(json!(build_profile()), info["build"]);
        assert!(
            info.get("server_time")
                .and_then(Value::as_str)
                .is_some_and(|time| time.ends_with(" UTC")),
            "the server time is in UTC: {info}"
        );

        let raw_connected_apis = client
            .get(format!("http://{address}{CONNECTED_APIS_PATH}"))
            .send()
            .await
            .expect("the server answers")
            .text()
            .await
            .expect("the connected APIs response is text");
        let connected_apis: Value =
            serde_json::from_str(&raw_connected_apis).expect("the connected APIs response is JSON");
        assert_sorted_json_keys(&raw_connected_apis, &connected_apis);
        assert_eq!(
            json!({
                "Binance": [{
                    "description": "test API",
                    "api": "wss://example",
                    "doc": "https://example/docs",
                }],
            }),
            connected_apis
        );
        task.abort();
    }
}
