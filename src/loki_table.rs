//! Loki's storage as a table.
//!
//! Two services behind one `TableProvider`: the index gateway says which chunks
//! a selector and a window touch, and the chunk store holds the chunks. Neither
//! is a file, so there is no `ListingTable` to lean on.
//!
//! The schema is the engine's usual contract — `timestamp`, `line`, `labels`,
//! plus a column per stream label — with the label columns coming from the
//! index when the catalog is opened. That is what lets a selector resolve to a
//! column here as it does over files, and the filter on that column is what this
//! provider turns back into a Loki selector.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, TimeZone, Utc};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::ScalarValue;
use datafusion::datasource::TableType;
use datafusion::error::Result;
use datafusion::logical_expr::{Expr, Operator, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;

use crate::chunk_exec::ChunkScan;
use crate::chunk_store::ChunkStore;
use crate::index_gateway::IndexGateway;
use crate::table::{TIMESTAMP, log_schema};

/// How far back to ask the index what labels exist, when nothing has said.
///
/// A schema is fixed when the catalog opens, where a query's window is not known
/// yet; a day is long enough to find the labels a live stream has and short
/// enough that the index can answer it. A store whose data is older than that —
/// a benchmark corpus, an archive — needs `?labels_since=` to say so, or it
/// opens with no labels at all and every selector fails.
pub const DEFAULT_LABELS_SINCE: chrono::TimeDelta = chrono::TimeDelta::days(1);

#[derive(Debug)]
pub struct LokiTable {
    gateway: IndexGateway,
    chunks: ChunkStore,
    /// How far back the schema's labels were read from.
    labels_since: chrono::TimeDelta,
    schema: SchemaRef,
    /// The label columns, in schema order, so a chunk's own labels can be
    /// matched onto them. Shared, because every partition of a scan needs them.
    labels: Arc<Vec<String>>,
}

impl LokiTable {
    /// Asks the index what labels exist and builds the schema around them.
    ///
    /// Retries, because a querier is usually started *beside* its gateway rather
    /// than after it: in a compose file or a Kubernetes rollout the two come up
    /// together, and failing on the first refused connection would let the start
    /// order decide whether the process lives.
    pub async fn open(
        gateway: IndexGateway,
        chunks: ChunkStore,
        labels_since: chrono::TimeDelta,
    ) -> Result<Self> {
        let through = Utc::now();
        let mut backoff = Duration::from_millis(250);
        let labels = loop {
            match gateway.label_names(through - labels_since, through).await {
                Ok(labels) => break labels,
                Err(e) if backoff <= Duration::from_secs(8) => {
                    eprintln!("ducktails: waiting for the index gateway: {e}");
                    tokio::time::sleep(backoff).await;
                    backoff *= 2;
                }
                Err(e) => return Err(e),
            }
        };

        // The canonical three, then a column per label, as every other catalog
        // presents them.
        let canonical = log_schema();
        let mut fields: Vec<Field> = canonical
            .fields()
            .iter()
            .take(3)
            .map(|field| field.as_ref().clone())
            .collect();
        fields.extend(
            labels
                .iter()
                .map(|label| Field::new(label, DataType::Utf8View, true)),
        );

        Ok(Self {
            gateway,
            chunks,
            labels_since,
            schema: Arc::new(Schema::new(fields)),
            labels: Arc::new(labels),
        })
    }

    /// The selector to ask the index for, read off the filters the planner
    /// pushed down.
    ///
    /// Only equality on a label column: that is what a `{job="app"}` selector
    /// becomes, and the index speaks the same language. Anything else stays
    /// above the scan, where DataFusion applies it to the rows.
    fn selector(&self, filters: &[Expr]) -> String {
        let mut matchers: Vec<String> = Vec::new();

        for filter in filters {
            if let Expr::BinaryExpr(binary) = filter
                && binary.op == Operator::Eq
                && let Expr::Column(column) = binary.left.as_ref()
                && let Expr::Literal(
                    // Either spelling: the planner writes `Utf8`, and type
                    // coercion rewrites it to match a `Utf8View` column.
                    ScalarValue::Utf8(Some(value)) | ScalarValue::Utf8View(Some(value)),
                    _,
                ) = binary.right.as_ref()
                && self.labels.contains(&column.name)
            {
                // Loki's own escaping: a selector is LogQL, and the gateway
                // parses it.
                matchers.push(format!(
                    "{}=\"{}\"",
                    column.name,
                    value.replace('"', "\\\"")
                ));
            }
        }

        format!("{{{}}}", matchers.join(","))
    }
}

/// The window a scan covers, read off the timestamp filters.
///
/// Loki's index needs one — "every chunk ever" is not a question it will answer
/// — so a query without bounds gets the same span the labels came from.
fn window(filters: &[Expr], since: chrono::TimeDelta) -> (DateTime<Utc>, DateTime<Utc>) {
    let mut from = None;
    let mut through = None;

    for filter in filters {
        if let Expr::BinaryExpr(binary) = filter
            && let Expr::Column(column) = binary.left.as_ref()
            && column.name == TIMESTAMP
            && let Expr::Literal(ScalarValue::TimestampNanosecond(Some(nanos), _), _) =
                binary.right.as_ref()
        {
            let at = Utc.timestamp_nanos(*nanos);
            match binary.op {
                Operator::Gt | Operator::GtEq => from = Some(at),
                Operator::Lt | Operator::LtEq => through = Some(at),
                _ => {}
            }
        }
    }

    let through = through.unwrap_or_else(Utc::now);
    (from.unwrap_or(through - since), through)
}

#[async_trait]
impl TableProvider for LokiTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    /// Inexact throughout: the index answers in whole chunks, so a chunk that
    /// overlaps the window arrives with lines outside it, and the filter above
    /// still has work to do.
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let (from, through) = window(filters, self.labels_since);
        let refs = self
            .gateway
            .chunk_refs(&self.selector(filters), from, through)
            .await?;

        // The refs are the plan; the chunks are read as the rows are pulled.
        // Fetching them here would mean every chunk in the window resident
        // before a single row moved.
        Ok(Arc::new(ChunkScan::new(
            self.chunks.clone(),
            refs,
            Arc::clone(&self.labels),
            self.schema(),
            projection,
            state.config().target_partitions(),
        )?))
    }
}
