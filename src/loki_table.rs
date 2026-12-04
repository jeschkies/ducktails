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

/// A stream label's type: one value per chunk, so a dictionary of few entries.
/// Parsed labels, which vary per row, stay `Utf8View` inside `labels`.
pub fn label_type() -> DataType {
    DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))
}

/// The canonical three columns, then a column per label, as every other catalog
/// presents them.
pub fn loki_schema(labels: &[String]) -> SchemaRef {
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
            .map(|label| Field::new(label, label_type(), true)),
    );
    Arc::new(Schema::new(fields))
}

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

        Ok(Self {
            gateway,
            chunks,
            labels_since,
            schema: loki_schema(&labels),
            labels: Arc::new(labels),
        })
    }

    /// The selector to ask the index for, read off the filters the planner
    /// pushed down.
    fn selector(&self, filters: &[Expr]) -> String {
        selector(&self.labels, filters)
    }
}

/// The text of a string literal, in whichever spelling the planner gave it.
///
/// `Utf8` as the query wrote it, `Utf8View` once coerced to a view column, and a
/// dictionary around either once coerced to a stream label column — which is
/// what a label's column is, so it is the case that matters most. Missing one
/// makes the selector empty, and the index refuses an empty selector.
fn text(literal: &ScalarValue) -> Option<&str> {
    match literal {
        ScalarValue::Utf8(Some(value)) | ScalarValue::Utf8View(Some(value)) => Some(value),
        ScalarValue::Dictionary(_, inner) => text(inner),
        _ => None,
    }
}

/// The selector to ask the index for: every equality on a label column.
///
/// Only equality on a label column: that is what a `{job="app"}` selector
/// becomes, and the index speaks the same language. Anything else stays above
/// the scan, where DataFusion applies it to the rows.
pub fn selector(labels: &[String], filters: &[Expr]) -> String {
    let mut matchers: Vec<String> = Vec::new();

    for filter in filters {
        if let Expr::BinaryExpr(binary) = filter
            && binary.op == Operator::Eq
            && let Expr::Column(column) = binary.left.as_ref()
            && let Expr::Literal(literal, _) = binary.right.as_ref()
            && let Some(value) = text(literal)
            && labels.contains(&column.name)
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

    // The index will not answer a selector with no matcher, or one that matches
    // the empty string: LogQL has no way to say "every stream". A scan with no
    // equality — an export of everything, say — asks for streams that have the
    // first label at all, which is how Loki's own tooling enumerates them.
    // A stream without that label is therefore not found.
    if matchers.is_empty()
        && let Some(label) = labels.first()
    {
        matchers.push(format!("{label}=~\".+\""));
    }

    format!("{{{}}}", matchers.join(","))
}

#[cfg(test)]
mod tests {
    use datafusion::logical_expr::{col, lit};

    use super::*;

    fn labels() -> Vec<String> {
        vec!["env".to_string(), "region".to_string()]
    }

    /// What the planner hands a scan for `{env="prod"}` over a stream label
    /// column: the literal has been coerced to the column's own type.
    #[test]
    fn a_dictionary_literal_is_still_a_matcher() {
        let literal = ScalarValue::Dictionary(
            Box::new(DataType::Int32),
            Box::new(ScalarValue::Utf8(Some("prod".to_string()))),
        );
        let filters = [col("env").eq(lit(literal))];

        assert_eq!(selector(&labels(), &filters), r#"{env="prod"}"#);
    }

    #[test]
    fn plain_and_view_literals_are_matchers_too() {
        let filters = [
            col("env").eq(lit("prod")),
            col("region").eq(lit(ScalarValue::Utf8View(Some("us".to_string())))),
        ];

        assert_eq!(selector(&labels(), &filters), r#"{env="prod",region="us"}"#);
    }

    #[test]
    fn only_equality_on_a_label_column_is_pushed() {
        let filters = [
            col("env").not_eq(lit("prod")),
            col("pod").eq(lit("p1")),
            col("region").eq(lit("us")),
        ];

        assert_eq!(selector(&labels(), &filters), r#"{region="us"}"#);
    }

    #[test]
    fn with_no_equality_it_asks_for_every_stream_that_has_a_label() {
        assert_eq!(selector(&labels(), &[]), r#"{env=~".+"}"#);
        // Not an equality, so it does not narrow the index's answer.
        let filters = [col("env").not_eq(lit("prod"))];
        assert_eq!(selector(&labels(), &filters), r#"{env=~".+"}"#);
    }

    #[test]
    fn a_quote_in_a_value_is_escaped() {
        let filters = [col("env").eq(lit(r#"a"b"#))];

        assert_eq!(selector(&labels(), &filters), r#"{env="a\"b"}"#);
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
