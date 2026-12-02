//! Loki's index gateway, as a client.
//!
//! The gateway is what a querier asks "which chunks cover this selector over
//! this window", and what answers the label endpoints. Asking it means a catalog
//! over Loki's storage needs no TSDB reader of its own — which is the whole
//! reason this exists rather than a file format.
//!
//! Times on the wire are milliseconds since the epoch, as Prometheus'
//! `model.Time` is. Selectors go as *text*: the gateway parses them itself, so
//! the query's own `{job="app"}` passes straight through.

use chrono::{DateTime, Utc};
use datafusion::error::{DataFusionError, Result};
use tonic::metadata::MetadataValue;
use tonic::transport::{Channel, Endpoint};
use tonic::{Request, Status};

use crate::proto::indexgatewaypb::index_gateway_client::IndexGatewayClient;
use crate::proto::indexgatewaypb::{
    ChunkRef, GetChunkRefRequest, IndexStatsRequest, IndexStatsResponse,
    LabelNamesForMetricNameRequest, LabelValuesForMetricNameRequest,
};

/// Loki's tenant when `auth_enabled` is false, and the one its own components
/// use. A real cluster passes a real one.
pub const DEFAULT_TENANT: &str = "fake";

/// "Every stream", spelled the one way the gateway accepts.
///
/// It parses `matchers` as LogQL unless the string is exactly this, so an empty
/// one comes back as `syntax error: unexpected $end` — Loki's own constant is
/// `syntax.EmptyMatchers = "{}"`.
const EVERY_STREAM: &str = "{}";

/// An opened connection to one gateway.
///
/// Cloning is cheap — `Channel` is a handle to a connection pool — which is what
/// lets a `TableProvider` hand copies to its partitions.
#[derive(Clone, Debug)]
pub struct IndexGateway {
    channel: Channel,
    tenant: String,
}

impl IndexGateway {
    /// Connects lazily: the address is checked now, the socket is opened on the
    /// first call. A catalog is opened while planning, where waiting on a
    /// network round trip would be a surprise.
    pub fn new(address: &str, tenant: &str) -> Result<Self> {
        let channel = Endpoint::from_shared(format!("http://{address}"))
            .map_err(|e| DataFusionError::Plan(format!("index gateway {address:?}: {e}")))?
            .tcp_nodelay(true)
            .connect_lazy();

        Ok(Self {
            channel,
            tenant: tenant.to_string(),
        })
    }

    /// Every call carries the tenant, as Loki's own clients do. With
    /// `auth_enabled: false` the gateway overrides it with `fake` anyway; with
    /// auth on, a call without it is rejected.
    fn request<T>(&self, message: T) -> Result<Request<T>> {
        let mut request = Request::new(message);
        let tenant = MetadataValue::try_from(self.tenant.as_str())
            .map_err(|e| DataFusionError::Plan(format!("tenant {:?}: {e}", self.tenant)))?;
        request.metadata_mut().insert("x-scope-orgid", tenant);
        Ok(request)
    }

    fn client(&self) -> IndexGatewayClient<Channel> {
        IndexGatewayClient::new(self.channel.clone())
    }

    /// The chunks a selector touches in a window.
    ///
    /// This is the pushdown: the gateway reads the index and answers with
    /// references, so nothing reads a chunk that cannot match.
    pub async fn chunk_refs(
        &self,
        selector: &str,
        from: DateTime<Utc>,
        through: DateTime<Utc>,
    ) -> Result<Vec<ChunkRef>> {
        let request = self.request(GetChunkRefRequest {
            from: from.timestamp_millis(),
            through: through.timestamp_millis(),
            matchers: selector.to_string(),
        })?;

        Ok(self
            .client()
            .get_chunk_ref(request)
            .await
            .map_err(|e| failed("GetChunkRef", e))?
            .into_inner()
            .refs)
    }

    /// Every label name in the window, which is what `/labels` answers.
    pub async fn label_names(
        &self,
        from: DateTime<Utc>,
        through: DateTime<Utc>,
    ) -> Result<Vec<String>> {
        let request = self.request(LabelNamesForMetricNameRequest {
            // Cortex's field for a metric name, which Loki keeps and never uses.
            metric_name: String::new(),
            from: from.timestamp_millis(),
            through: through.timestamp_millis(),
            matchers: EVERY_STREAM.to_string(),
        })?;

        Ok(self
            .client()
            .label_names_for_metric_name(request)
            .await
            .map_err(|e| failed("LabelNamesForMetricName", e))?
            .into_inner()
            .values)
    }

    /// One label's values, which is what `/label/{name}/values` answers.
    pub async fn label_values(
        &self,
        label: &str,
        from: DateTime<Utc>,
        through: DateTime<Utc>,
    ) -> Result<Vec<String>> {
        let request = self.request(LabelValuesForMetricNameRequest {
            metric_name: String::new(),
            label_name: label.to_string(),
            from: from.timestamp_millis(),
            through: through.timestamp_millis(),
            matchers: EVERY_STREAM.to_string(),
        })?;

        Ok(self
            .client()
            .label_values_for_metric_name(request)
            .await
            .map_err(|e| failed("LabelValuesForMetricName", e))?
            .into_inner()
            .values)
    }

    /// What a selector would read: streams, chunks, bytes and entries.
    pub async fn stats(
        &self,
        selector: &str,
        from: DateTime<Utc>,
        through: DateTime<Utc>,
    ) -> Result<IndexStatsResponse> {
        let request = self.request(IndexStatsRequest {
            from: from.timestamp_millis(),
            through: through.timestamp_millis(),
            matchers: selector.to_string(),
        })?;

        Ok(self
            .client()
            .get_stats(request)
            .await
            .map_err(|e| failed("GetStats", e))?
            .into_inner())
    }
}

/// A gateway that says no is the caller's problem as often as ours — an unknown
/// label, a selector it cannot parse — so the message carries its own words.
fn failed(call: &str, status: Status) -> DataFusionError {
    DataFusionError::Execution(format!(
        "index gateway {call}: {} ({})",
        status.message(),
        status.code()
    ))
}
