//! LogQL AST → DataFusion `LogicalPlan`.
//!
//! Shaped like DataFusion's own SQL frontend: `SqlToRel` turns a SQL AST into a
//! `LogicalPlan` against a `TableSource`, and `SessionContext::execute_logical_plan`
//! runs it. Nothing here consults a catalog or executes anything, so this stage
//! is synchronous and testable by asserting on plan shape.
//!
//! The query's entry points live here; the pieces they are built from are split
//! by what they do: `pipeline` resolves labels and plans the stages, `filter`
//! turns selectors and filters into predicates, and `metric` plans the
//! aggregations.

mod filter;
mod metric;
mod pipeline;

use chrono::{DateTime, Utc};
use datafusion::common::ScalarValue;
use datafusion::error::{DataFusionError, Result};
use datafusion::functions_aggregate::expr_fn::max;
use datafusion::logical_expr::{Expr as DfExpr, LogicalPlan, col, lit};

use crate::catalog::Catalog;
use crate::parser::{Expr, LogQuery, MetricQuery};
use crate::query::{Direction, Query};
use crate::table::{TIMESTAMP, is_label};

use metric::{plan_range_aggregation, plan_vector_aggregation};
use pipeline::log_builder;

/// Loki caps how many points a range query may produce, and so does this: a
/// one-second step across a month is a mistake, not a query.
const MAX_POINTS: i64 = 11_000;

/// Plans `query` over the files matched by the `source` glob.
///
/// `source` doubles as the table name, so `EXPLAIN` output names the glob —
/// the same read as DuckDB's `SELECT * FROM '/var/log/*.log'`.
pub fn plan(catalog: &Catalog, query: &Query) -> Result<LogicalPlan> {
    match &query.expr {
        Expr::Log(log_query) => plan_log_query(catalog, log_query, query),
        Expr::Metric(MetricQuery::Range(aggregation)) => {
            plan_range_aggregation(catalog, aggregation, query)
        }
        Expr::Metric(MetricQuery::Vector(aggregation)) => {
            plan_vector_aggregation(catalog, aggregation, query)
        }
    }
}

/// Plans a log query: the pipeline, bounded by the window, ordered and cut to
/// the limit.
///
/// The order is part of the answer rather than a convenience — "the newest
/// hundred lines" only means anything once the rows are sorted — so the sort
/// belongs in the plan rather than in whatever consumes it.
fn plan_log_query(catalog: &Catalog, log_query: &LogQuery, query: &Query) -> Result<LogicalPlan> {
    // A log query answers with its labels, so its parser stages build the lot.
    let mut builder = log_builder(catalog, log_query, None)?;

    if let Some(predicate) = window_predicate(query.start, query.end)? {
        builder = builder.filter(predicate)?;
    }

    let order = match query.direction {
        Direction::Backward => col(TIMESTAMP).sort(false, false),
        Direction::Forward => col(TIMESTAMP).sort(true, false),
    };
    builder = builder.sort(vec![order])?;

    if let Some(limit) = query.limit {
        builder = builder.limit(0, Some(limit))?;
    }

    builder.build()
}

/// `(start, end]` as a predicate, or `None` when the window is unbounded.
///
/// Half-open at the start, as Loki's range selectors are, so adjacent windows
/// neither overlap nor drop a line between them.
fn window_predicate(
    start: Option<DateTime<Utc>>,
    end: Option<DateTime<Utc>>,
) -> Result<Option<DfExpr>> {
    let bound = |at: DateTime<Utc>| -> Result<DfExpr> {
        at.timestamp_nanos_opt().map(instant).ok_or_else(|| {
            DataFusionError::Plan(format!(
                "{at} is outside the range of nanosecond timestamps"
            ))
        })
    };

    Ok(match (start, end) {
        (None, None) => None,
        (Some(start), None) => Some(col(TIMESTAMP).gt(bound(start)?)),
        (None, Some(end)) => Some(col(TIMESTAMP).lt_eq(bound(end)?)),
        (Some(start), Some(end)) => Some(
            col(TIMESTAMP)
                .gt(bound(start)?)
                .and(col(TIMESTAMP).lt_eq(bound(end)?)),
        ),
    })
}

/// Plans `max(timestamp)` over the catalog.
///
/// The default instant to evaluate a metric query at. Loki's API defaults `time`
/// to wall-clock now, which works because Loki holds recent data; a file can be
/// arbitrarily old, so the newest line in the data is the useful default here.
pub fn plan_newest(catalog: &Catalog) -> Result<LogicalPlan> {
    catalog
        .scan()?
        .aggregate(
            Vec::<DfExpr>::new(),
            vec![max(col(TIMESTAMP)).alias(TIMESTAMP)],
        )?
        .build()
}

/// The label names a catalog carries, which is what `/labels` answers.
///
/// No query runs: the names are in the schema, so a catalog that knows its
/// labels — a file, a mapped Parquet table — answers without touching data.
pub fn label_names(catalog: &Catalog) -> Result<Vec<String>> {
    Ok(catalog
        .scan()?
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .filter(|name| is_label(name))
        .collect())
}

/// Plans the distinct values of one label, which is what `/label/{name}/values`
/// answers.
///
/// Grouping rather than `DISTINCT`, because that is what `DISTINCT` lowers to
/// anyway, and the window keeps the answer to what the caller asked about.
pub fn plan_label_values(
    catalog: &Catalog,
    name: &str,
    start: Option<DateTime<Utc>>,
    end: Option<DateTime<Utc>>,
) -> Result<LogicalPlan> {
    if !label_names(catalog)?.iter().any(|label| label == name) {
        return Err(DataFusionError::Plan(format!(
            "label {name:?}: this source has no such label"
        )));
    }

    let mut builder = catalog.scan()?;
    if let Some(predicate) = window_predicate(start, end)? {
        builder = builder.filter(predicate)?;
    }

    builder
        .aggregate(vec![col(name)], Vec::<DfExpr>::new())?
        .sort(vec![col(name).sort(true, false)])?
        .build()
}

/// A timestamp literal of the same type as the `timestamp` column.
fn instant(nanos: i64) -> DfExpr {
    lit(ScalarValue::TimestampNanosecond(Some(nanos), None))
}
