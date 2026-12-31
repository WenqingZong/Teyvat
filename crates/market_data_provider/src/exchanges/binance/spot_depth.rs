//! Binance spot order book snapshots: the REST call that starts a local book.

use std::future::Future;

use anyhow::{Context, Result};
use serde::Deserialize;
use tracing::info;
use url::Url;

use crate::exchanges::binance::endpoint::spot_depth;
use crate::exchanges::binance::venue_stream::venue_symbol;
use crate::order_book_state::OrderBookSnapshot;
use layline::rate_limit::FixedWindow;
use layline::rest::RestClient;
use layline::time::{get_current_timestamp_nanoseconds, get_monotonic_timestamp_nanoseconds};
use layline::types::{FixedDecimal, Instrument, LatencyMetric, PriceLevel};

const SNAPSHOT_LIMIT: u16 = 1000;

pub(crate) trait DepthSnapshotSource: Clone + Send + 'static {
    fn fetch(
        &self,
        instrument: Instrument,
    ) -> impl Future<Output = Result<OrderBookSnapshot>> + Send;
}

#[derive(Clone)]
pub(crate) struct HttpDepthSnapshots {
    rest_client: RestClient<FixedWindow>,
    demo: bool,
}

#[derive(Deserialize)]
struct SnapshotBody {
    #[serde(rename = "lastUpdateId")]
    last_update_id: u64,
    bids: Vec<(FixedDecimal, FixedDecimal)>,
    asks: Vec<(FixedDecimal, FixedDecimal)>,
}

impl HttpDepthSnapshots {
    pub(crate) fn new(demo: bool, rest_client: RestClient<FixedWindow>) -> Self {
        Self { rest_client, demo }
    }
}

impl DepthSnapshotSource for HttpDepthSnapshots {
    fn fetch(
        &self,
        instrument: Instrument,
    ) -> impl Future<Output = Result<OrderBookSnapshot>> + Send {
        let rest_client = self.rest_client.clone();
        let endpoint = spot_depth(self.demo);
        async move {
            let symbol = venue_symbol(instrument);
            let mut url = Url::parse(endpoint.url).expect("the spot depth URL is valid");
            url.query_pairs_mut()
                .append_pair("symbol", &symbol)
                .append_pair("limit", &SNAPSHOT_LIMIT.to_string());
            info!("requesting spot depth snapshot: {url}");
            let response = rest_client
                .get(endpoint.host, endpoint.weight, &url)
                .await
                .context("failed to request a spot depth snapshot")?;
            let status = response.status();
            info!("{url} answered {status}");
            let body: SnapshotBody = response
                .error_for_status()
                .context("spot depth snapshot returned an error status")?
                .json()
                .await
                .context("failed to parse a spot depth snapshot")?;
            let sequence = body.last_update_id;
            let bids = body.bids.len();
            let asks = body.asks.len();
            info!("{url}: sequence {sequence}, {bids} bids, {asks} asks");
            let monotonic_time_nanoseconds = get_monotonic_timestamp_nanoseconds();
            let latency_metric = LatencyMetric::new_with_wall_time(
                get_current_timestamp_nanoseconds(),
                monotonic_time_nanoseconds,
            );
            Ok(OrderBookSnapshot {
                sequence,
                exchange_time_nanoseconds: None,
                latency_metric,
                bids: body.bids.into_iter().map(PriceLevel::from).collect(),
                asks: body.asks.into_iter().map(PriceLevel::from).collect(),
            })
        }
    }
}
