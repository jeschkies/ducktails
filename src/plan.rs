//! LogQL AST → DataFusion `LogicalPlan`.
//!
//! Shaped like DataFusion's own SQL frontend: `SqlToRel` turns a SQL AST into a
//! `LogicalPlan` against a `TableSource`, and `SessionContext::execute_logical_plan`
//! runs it. Nothing here consults a catalog or executes anything, so this stage
//! is synchronous and testable by asserting on plan shape.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::{DFSchema, ScalarValue, UnnestOptions};
use datafusion::error::{DataFusionError, Result};
use datafusion::functions::expr_fn::{coalesce, contains, greatest, least, octet_length};
use datafusion::functions_aggregate::expr_fn::{avg, count, count_distinct, max, min, sum};
use datafusion::functions_nested::expr_fn::{array_concat, gen_series};
use datafusion::logical_expr::{
    Expr as DfExpr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, Operator, binary_expr, cast,
    col, lit, not, try_cast, when,
};

use crate::catalog::Catalog;
use crate::parser::{
    Expr, Grouping, LabelFilter, LabelFilterOp, LabelValue, LineFilter, LineFilterOp, LogQuery,
    MatchOp, Matcher, MetricQuery, RangeAggregation, RangeOp, Selector, Stage, VectorAggregation,
    VectorOp,
};
use crate::query::{Direction, Query};
use crate::table::{LABELS, LINE, TIMESTAMP, VALUE, is_label};
use crate::udf::{
    Compare, Kind, label_bytes, label_compare, label_duration, label_set, label_value,
    labels_fingerprint, labels_without, logfmt_field, logfmt_parse,
};

/// How many series a group holds, which `avg` divides by.
const SERIES: &str = "series";

/// The instants a row falls within, and one of them once unnested.
const INSTANTS: &str = "instants";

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

/// Everything a metric query shares with a log query: the scan, the selector and
/// the pipeline. Hands back the builder so an aggregation can keep building.
///
/// `shred` decides what a parser stage produces — see `shredded_labels`. `None`
/// builds the whole label set; `Some(names)` gives those labels columns of their
/// own and builds nothing else.
fn log_builder(
    catalog: &Catalog,
    log_query: &LogQuery,
    shred: Option<&[String]>,
) -> Result<LogicalPlanBuilder> {
    let mut builder = catalog.scan()?;

    // What a label means to a *selector* is whatever the catalog exposes, since
    // no stage has run yet.
    let catalog_schema = Arc::new(builder.schema().as_ref().clone());

    // A selector is a conjunction, so it collapses into a single `Filter`.
    if let Some(predicate) = selector_predicate(&log_query.selector, &catalog_schema)? {
        builder = builder.filter(predicate)?;
    }

    // Where a label that is no column comes from, which a parser stage decides
    // by running — before one, a line has no labels to read.
    let mut labels = Labels::Set;

    // Each pipeline stage is its own node: order is semantic (§3), and a later
    // `| json` will read the output of the filters above it.
    for stage in &log_query.pipeline {
        // A filter resolves against what the stages above it produced, which is
        // how a shredded label reads as a column rather than a list entry.
        let schema = Arc::new(builder.schema().as_ref().clone());

        builder = match stage {
            Stage::LabelFilter(filter) => {
                builder.filter(label_predicate(filter, &schema, &catalog_schema, labels)?)?
            }
            Stage::Line(filter) => builder.filter(line_predicate(filter))?,
            // A parser stage is a `Projection`, not a `Filter`: it writes the
            // labels it extracted and leaves the row count alone.
            //
            // It also settles where a filter above it reads a label: out of the
            // line, rather than out of the list it just wrote. The optimizer
            // inlines a projection's expression into a filter above it, so
            // reading that list costs a second parse of the whole line, where
            // reading the line costs a parse that keeps one value.
            //
            // Not yet implemented: Loki suffixes a colliding key with
            // `_extracted`, so duplicates currently survive and precedence is
            // undefined. `labels` accumulates rather than being replaced, so
            // chained parser stages each see the previous stage's output.
            Stage::Logfmt => {
                labels = Labels::Line;
                match shred {
                    None => builder.project(
                        vec![
                            col(TIMESTAMP),
                            col(LINE),
                            array_concat(vec![col(LABELS), logfmt_parse().call(vec![col(LINE)])])
                                .alias(LABELS),
                        ]
                        .into_iter()
                        .chain(label_columns(&catalog_schema))
                        .collect::<Vec<_>>(),
                    )?,
                    // Shredded: a column per label something *above* the
                    // pipeline reads, parsed straight out of the line. Every
                    // other label is work with nowhere to go, so it is never
                    // built — DuckDB shreds a JSON column the same way, keeping
                    // the fields a query touches and leaving the rest alone.
                    //
                    // A column only for what the plan above needs, for the
                    // reason above: a label that is both filtered and projected
                    // would be parsed twice.
                    Some(names) => {
                        builder.project(kept_columns(&catalog_schema).into_iter().chain(
                            names.iter().map(|name| {
                                logfmt_field()
                                    .call(vec![col(LINE), lit(name.clone())])
                                    .alias(name.clone())
                            }),
                        ))?
                    }
                }
            }
        };
    }

    Ok(builder)
}

/// Where a label that the catalog does not carry as a column comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Labels {
    /// The `labels` list, which a parser stage filled with everything it found.
    Set,
    /// The line itself, parsed on demand: what a shredded parser stage leaves
    /// the labels it was not asked to export.
    Line,
}

/// What a parser stage should extract, or `None` for the whole label set.
///
/// A metric query answers with samples, so the only labels it needs are the ones
/// it groups by — those become columns, and the rest are never built. Everything
/// else keeps the set:
///
/// - a **log query** answers *with* its labels, so they are part of the result;
/// - `without (…)` keys on the labels that *remain*, which it cannot know in
///   advance;
/// - `avg`, `count`, `min` and `max` identify a series by its full label set.
fn shredded_labels(
    log_query: &LogQuery,
    grouping: Option<&Grouping>,
    catalog_schema: &DFSchema,
) -> Option<Vec<String>> {
    // Nothing to shred: the stage writes `labels` and the planner reads it.
    if !log_query
        .pipeline
        .iter()
        .any(|stage| matches!(stage, Stage::Logfmt))
    {
        return None;
    }

    let mut names: Vec<String> = match grouping {
        Some(Grouping::By(by)) => by.clone(),
        Some(Grouping::Without(_)) => return None,
        None => Vec::new(),
    };

    // A label the catalog carries is already a column, so there is nothing to
    // extract; a label named after one of the fixed columns has nowhere to go, so
    // the query keeps the list rather than silently losing it.
    names.retain(|name| !is_label_column(name, catalog_schema));
    if names.iter().any(|name| !is_label(name)) {
        return None;
    }

    names.sort();
    names.dedup();
    Some(names)
}

/// The catalog's own schema, which is what a label means before any stage runs.
fn catalog_schema(catalog: &Catalog) -> Result<Arc<DFSchema>> {
    Ok(Arc::new(catalog.scan()?.schema().as_ref().clone()))
}

/// What every projection in the pipeline carries through unchanged.
fn kept_columns(catalog_schema: &DFSchema) -> Vec<DfExpr> {
    [col(TIMESTAMP), col(LINE), col(LABELS)]
        .into_iter()
        .chain(label_columns(catalog_schema))
        .collect()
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

/// A row's series identity: every label it carries, in canonical form.
///
/// One expression covering both places a label can live, so everything above it
/// — grouping, output — sees a single label set rather than a column here and a
/// list entry there.
fn series_labels(schema: &DFSchema) -> DfExpr {
    let mut args = vec![col(LABELS)];
    for label in label_columns(schema) {
        let name = label.schema_name().to_string();
        // Cast, so a catalog whose label column is `Utf8` — a Parquet table, say
        // — needs no special case inside the UDF.
        args.push(lit(name));
        args.push(cast(label, DataType::Utf8View));
    }
    label_set().call(args)
}

/// The instants a range query is evaluated at: `start`, `start + step`, … up to
/// `end`, in nanoseconds.
struct Grid {
    start: i64,
    /// The last instant on the grid, which is `end` only when the step divides
    /// the window evenly.
    last: i64,
    step: i64,
}

/// `None` when the query asks for a single instant rather than a series of them.
fn grid(query: &Query) -> Result<Option<Grid>> {
    let Some(step) = query.step else {
        return Ok(None);
    };

    let (Some(start), Some(end)) = (query.start, query.end) else {
        return Err(DataFusionError::Plan(
            "a range query needs a start and an end to step between".to_string(),
        ));
    };
    let (Some(start), Some(end)) = (start.timestamp_nanos_opt(), end.timestamp_nanos_opt()) else {
        return Err(DataFusionError::Plan(
            "the window is outside the range of nanosecond timestamps".to_string(),
        ));
    };

    let step = i64::try_from(step.as_nanos())
        .ok()
        .filter(|step| *step > 0)
        .ok_or_else(|| DataFusionError::Plan("the step must be a positive duration".to_string()))?;

    let points = (end - start).max(0) / step + 1;
    if points > MAX_POINTS {
        return Err(DataFusionError::Plan(format!(
            "this window and step would produce {points} points; the limit is {MAX_POINTS}"
        )));
    }

    Ok(Some(Grid {
        start,
        last: start + (points - 1) * step,
        step,
    }))
}

/// The instants a row belongs to: every grid point `T` whose window
/// `(T - range, T]` covers the row.
///
/// `T >= ts` and `T < ts + range`, rounded onto the grid and clamped to it. The
/// clamping also covers the rounding: integer division truncates toward zero, so
/// a row *before* `start` would round the wrong way without it.
fn row_instants(grid: &Grid, range: i64) -> DfExpr {
    let nanos = cast(col(TIMESTAMP), DataType::Int64);
    let start = lit(grid.start);
    let step = lit(grid.step);

    let first = start.clone()
        + ((nanos.clone() - start.clone() + step.clone() - lit(1_i64)) / step.clone())
            * step.clone();
    let last =
        start.clone() + ((nanos + lit(range - 1) - start.clone()) / step.clone()) * step.clone();

    gen_series(
        greatest(vec![first, start]),
        least(vec![last, lit(grid.last)]),
        step,
    )
}

/// A timestamp literal of the same type as the `timestamp` column.
fn instant(nanos: i64) -> DfExpr {
    lit(ScalarValue::TimestampNanosecond(Some(nanos), None))
}

/// The window a range selector covers at `query`'s instant, as `(start, end]`.
///
/// A range selector says how far back to look, so this needs only the instant to
/// look back *from* — which is why Loki's instant query takes a `time` and no
/// range of its own, and why `start` plays no part here.
///
/// Half-open at the start, as Loki is: a line exactly `range` old belongs to the
/// previous window.
fn range_window(aggregation: &RangeAggregation, query: &Query) -> Result<(i64, i64)> {
    let now = query.end.ok_or_else(|| {
        DataFusionError::Plan("a metric query needs an instant to evaluate at".to_string())
    })?;
    let end = now.timestamp_nanos_opt().ok_or_else(|| {
        DataFusionError::Plan(format!(
            "{now} is outside the range of nanosecond timestamps"
        ))
    })?;
    let start = i64::try_from(aggregation.range.as_nanos())
        .ok()
        .and_then(|range| end.checked_sub(range))
        .ok_or_else(|| {
            DataFusionError::Plan(format!(
                "a range of {:?} reaches outside the range of nanosecond timestamps",
                aggregation.range
            ))
        })?;
    Ok((start, end))
}

/// What a range aggregation counts: lines, or the bytes those lines hold.
fn range_value(aggregation: &RangeAggregation) -> DfExpr {
    match aggregation.op {
        RangeOp::CountOverTime | RangeOp::Rate => count(lit(1)),
        RangeOp::BytesOverTime | RangeOp::BytesRate => sum(octet_length(col(LINE))),
    }
}

/// The rates are the `_over_time` sums over the window, which is the only thing
/// separating the two pairs — so this is applied to whatever the sum turned out
/// to be, including an average of sums.
fn range_sample(aggregation: &RangeAggregation, value: DfExpr) -> DfExpr {
    match aggregation.op {
        RangeOp::CountOverTime | RangeOp::BytesOverTime => value,
        RangeOp::Rate | RangeOp::BytesRate => value / lit(aggregation.range.as_secs_f64()),
    }
}

/// What a range aggregation's samples are keyed on.
enum GroupBy<'a> {
    /// Every label the catalog carries — a bare range aggregation's series. For
    /// a catalog whose labels are columns that is exactly Loki's series, bar the
    /// labels a parser stage extracted.
    CatalogLabels,
    /// What a vector operator groups by, folded into the aggregate.
    Grouping(Option<&'a Grouping>),
}

/// The columns a grouping keys on, read off the pipeline.
///
/// `by (…)` names its labels, so each becomes a column of its own and the result
/// reads like any other. `without (…)` cannot: which labels remain depends on
/// the data, so the key is the label *set* with those names removed, and the
/// output layer renders it from the `labels` column.
fn grouping_keys(grouping: Option<&Grouping>, schema: &DFSchema) -> Vec<DfExpr> {
    match grouping {
        Some(Grouping::By(names)) => names
            .iter()
            .map(|name| label_expr(name, schema, Labels::Set).alias(name))
            .collect(),
        Some(Grouping::Without(names)) => vec![without_labels(series_labels(schema), names)],
        // No grouping collapses everything into one series.
        None => Vec::new(),
    }
}

/// The same, applied to a label set that an inner aggregate already built.
fn regrouping_keys(grouping: Option<&Grouping>) -> Vec<DfExpr> {
    match grouping {
        Some(Grouping::By(names)) => names
            .iter()
            .map(|name| {
                label_value()
                    .call(vec![col(LABELS), lit(name.clone())])
                    .alias(name)
            })
            .collect(),
        Some(Grouping::Without(names)) => vec![without_labels(col(LABELS), names)],
        None => Vec::new(),
    }
}

fn without_labels(labels: DfExpr, names: &[String]) -> DfExpr {
    labels_without()
        .call(
            [labels]
                .into_iter()
                .chain(names.iter().map(|name| lit(name.clone())))
                .collect(),
        )
        .alias(LABELS)
}

/// One aggregate over the window, keyed as `group_by` says.
fn plan_range_samples(
    catalog: &Catalog,
    aggregation: &RangeAggregation,
    query: &Query,
    group_by: GroupBy,
) -> Result<LogicalPlan> {
    let (start, end) = range_window(aggregation, query)?;
    let value = range_value(aggregation);
    let sample = range_sample(aggregation, col(VALUE));

    let catalog_schema = catalog_schema(catalog)?;
    let grouping = match group_by {
        GroupBy::CatalogLabels => None,
        GroupBy::Grouping(grouping) => grouping,
    };
    let shred = shredded_labels(&aggregation.query, grouping, &catalog_schema);

    let builder = log_builder(catalog, &aggregation.query, shred.as_deref())?;
    let schema = Arc::new(builder.schema().as_ref().clone());
    let series: Vec<DfExpr> = match group_by {
        // The catalog's own labels, not the pipeline's: a shredded column is a
        // column like any other, and taking it as part of the series key would
        // make `count_over_time({} | logfmt | level="error" [5m])` key on `level`
        // only because the filter mentioned it.
        GroupBy::CatalogLabels => label_columns(&catalog_schema),
        GroupBy::Grouping(grouping) => grouping_keys(grouping, &schema),
    };

    // A range query keys on the instant as well as the series, so the same
    // aggregate answers both shapes — it just gains a column.
    if let Some(grid) = grid(query)? {
        let range = i64::try_from(aggregation.range.as_nanos()).map_err(|_| {
            DataFusionError::Plan(format!("a range of {:?} is too long", aggregation.range))
        })?;

        // The series expressions are evaluated once here, because the aggregate
        // below groups by the *unnested* rows and cannot see the pipeline's
        // columns any more.
        let named: Vec<DfExpr> = series
            .iter()
            .map(|label| label.clone().alias(label.schema_name().to_string()))
            .collect();
        let keys: Vec<DfExpr> = series
            .iter()
            .map(|label| col(label.schema_name().to_string()))
            .collect();

        return builder
            // Anything too old to reach the first instant, or newer than the
            // last, belongs to no window at all.
            .filter(
                col(TIMESTAMP)
                    .gt(instant(grid.start - range))
                    .and(col(TIMESTAMP).lt_eq(instant(grid.last))),
            )?
            .project(
                named
                    .into_iter()
                    .chain([col(LINE), row_instants(&grid, range).alias(INSTANTS)])
                    .collect::<Vec<_>>(),
            )?
            // One row per instant the line belongs to. A line that reaches none
            // of them — a step wider than the range leaves gaps — yields an
            // empty list, and dropping those is why nulls are not preserved.
            .unnest_column_with_options(INSTANTS, UnnestOptions::new().with_preserve_nulls(false))?
            .aggregate(
                keys.iter()
                    .cloned()
                    .chain([col(INSTANTS)])
                    .collect::<Vec<_>>(),
                vec![value.alias(VALUE)],
            )?
            // Samples ascend in time within a series, which is part of the
            // answer: a matrix whose points are shuffled is not a time series.
            .sort(
                keys.iter()
                    .map(|label| label.clone().sort(true, false))
                    .chain([col(INSTANTS).sort(true, false)])
                    .collect::<Vec<_>>(),
            )?
            .project(
                keys.into_iter()
                    .chain([
                        cast(
                            col(INSTANTS),
                            DataType::Timestamp(TimeUnit::Nanosecond, None),
                        )
                        .alias(TIMESTAMP),
                        sample.alias(VALUE),
                    ])
                    .collect::<Vec<_>>(),
            )?
            .build();
    }

    builder
        .filter(
            col(TIMESTAMP)
                .gt(instant(start))
                .and(col(TIMESTAMP).lt_eq(instant(end))),
        )?
        .aggregate(series.clone(), vec![value.alias(VALUE)])?
        .project(
            series
                .iter()
                .map(|label| col(label.schema_name().to_string()))
                .chain([instant(end).alias(TIMESTAMP), sample.alias(VALUE)])
                .collect::<Vec<_>>(),
        )?
        .build()
}

fn plan_range_aggregation(
    catalog: &Catalog,
    aggregation: &RangeAggregation,
    query: &Query,
) -> Result<LogicalPlan> {
    plan_range_samples(catalog, aggregation, query, GroupBy::CatalogLabels)
}

/// The label columns of `schema`, in schema order.
///
/// These are a catalog's stream labels — the series key of a metric query, and
/// the labels a selector can match on.
fn label_columns(schema: &DFSchema) -> Vec<DfExpr> {
    schema
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .filter(|name| is_label(name))
        .map(col)
        .collect()
}

fn is_label_column(name: &str, schema: &DFSchema) -> bool {
    is_label(name) && schema.has_column_with_unqualified_name(name)
}

/// A label is a column when the catalog materialises it, and an entry in the
/// `labels` list otherwise.
///
/// The column form is the one worth having: it sits in a `Filter` above the
/// scan, so a source can push it down. A `label_value` call is opaque by
/// comparison and can only run once rows exist.
fn label_expr(name: &str, schema: &DFSchema, labels: Labels) -> DfExpr {
    if is_label_column(name, schema) {
        return col(name);
    }

    match labels {
        Labels::Set => label_value().call(vec![col(LABELS), lit(name)]),
        Labels::Line => logfmt_field().call(vec![col(LINE), lit(name)]),
    }
}

/// A label filter, in the three shapes Loki gives one.
///
/// Loki's semantics here are not uniform, and the difference is deliberate:
///
/// - a **string** filter reads a missing label as `""`, so `| level!="error"`
///   keeps a line that has no `level` at all;
/// - a **numeric, duration or bytes** filter drops a line whose label is
///   missing, but *keeps* one whose label is present and unparseable, tagging it
///   `__error__="LabelFilterErr"` so the user sees the bad data rather than
///   silently losing the line. We have no `__error__` label, so such a line is
///   kept unflagged: the rows match Loki, the explanation does not.
fn label_predicate(
    filter: &LabelFilter,
    schema: &DFSchema,
    catalog_schema: &DFSchema,
    labels: Labels,
) -> Result<DfExpr> {
    let value = label_expr(&filter.label, schema, labels);

    if let LabelValue::String(text) = &filter.value {
        return string_label_predicate(value, filter, text);
    }

    // A typed comparison on text goes through one UDF call rather than the
    // three-branch `CASE` below: the optimizer rewrites that `CASE` into boolean
    // logic and duplicates the value expression, so a label that has to be
    // *read* — parsed out of a line, or looked up in `labels` — would be read
    // three times per row.
    //
    // A label the catalog materialises as a number is the other way round: the
    // comparison is a vectorised kernel over a column the source may even push
    // down, and duplicating a column reference costs nothing.
    let vectorised = is_label_column(&filter.label, catalog_schema)
        && value
            .get_type(catalog_schema)
            .is_ok_and(|data_type| data_type.is_numeric());
    if !vectorised {
        return compare_label(filter, value);
    }

    match &filter.value {
        LabelValue::Number(number) => {
            let parsed = try_cast(value.clone(), DataType::Float64);
            numeric_label_predicate(value, parsed, filter, lit(*number))
        }
        LabelValue::Duration(duration) => {
            let nanos = i64::try_from(duration.as_nanos()).map_err(|_| {
                DataFusionError::Plan(format!(
                    "label filter on {:?}: {duration:?} is too long to compare",
                    filter.label
                ))
            })?;
            let parsed = label_duration().call(vec![value.clone()]);
            numeric_label_predicate(value, parsed, filter, lit(nanos))
        }
        LabelValue::Bytes(bytes) => {
            let parsed = label_bytes().call(vec![value.clone()]);
            numeric_label_predicate(value, parsed, filter, lit(*bytes))
        }
        LabelValue::String(_) => Err(DataFusionError::Internal(
            "a string label filter is handled above".to_string(),
        )),
    }
}

/// One call: the parse and the comparison together.
///
/// Everything is compared as `f64` — seconds for a duration, bytes for a size —
/// which is exact for any value a log line realistically carries, and loses
/// precision only above 2^53 bytes.
fn compare_label(filter: &LabelFilter, value: DfExpr) -> Result<DfExpr> {
    let compare = match filter.op {
        LabelFilterOp::Eq => Compare::Eq,
        LabelFilterOp::Neq => Compare::Neq,
        LabelFilterOp::Gt => Compare::Gt,
        LabelFilterOp::Gte => Compare::Gte,
        LabelFilterOp::Lt => Compare::Lt,
        LabelFilterOp::Lte => Compare::Lte,
        op => {
            return Err(DataFusionError::Plan(format!(
                "label filter on {:?}: {op:?} needs a string on the right",
                filter.label
            )));
        }
    };

    let (kind, literal) = match &filter.value {
        LabelValue::Number(number) => (Kind::Number, *number),
        LabelValue::Duration(duration) => (Kind::Duration, duration.as_secs_f64()),
        LabelValue::Bytes(bytes) => (Kind::Bytes, *bytes as f64),
        LabelValue::String(_) => {
            return Err(DataFusionError::Internal(
                "a string label filter does not compare numerically".to_string(),
            ));
        }
    };

    // The kind and the comparison pick the function; only the label's text and
    // the value it is compared against are arguments.
    Ok(label_compare(kind, compare).call(vec![value, lit(literal)]))
}

fn string_label_predicate(value: DfExpr, filter: &LabelFilter, text: &str) -> Result<DfExpr> {
    // A missing label compares as the empty string, which is what makes `!=`
    // keep a line that lacks the label entirely.
    let value = coalesce(vec![value, lit("")]);

    Ok(match filter.op {
        LabelFilterOp::Eq => value.eq(lit(text)),
        LabelFilterOp::Neq => value.not_eq(lit(text)),
        // Fully anchored, like a selector matcher and unlike a line filter.
        LabelFilterOp::Re => binary_expr(value, Operator::RegexMatch, lit(format!("^(?:{text})$"))),
        LabelFilterOp::Nre => {
            binary_expr(value, Operator::RegexNotMatch, lit(format!("^(?:{text})$")))
        }
        op => {
            return Err(DataFusionError::Plan(format!(
                "label filter on {:?}: {op:?} needs a number, duration or byte size, not a string",
                filter.label
            )));
        }
    })
}

/// The three-way outcome a numeric, duration or bytes filter has: `value` tells
/// absent from present, `parsed` tells parsed from unparseable.
fn numeric_label_predicate(
    value: DfExpr,
    parsed: DfExpr,
    filter: &LabelFilter,
    literal: DfExpr,
) -> Result<DfExpr> {
    let op = match filter.op {
        LabelFilterOp::Eq => Operator::Eq,
        LabelFilterOp::Neq => Operator::NotEq,
        LabelFilterOp::Gt => Operator::Gt,
        LabelFilterOp::Gte => Operator::GtEq,
        LabelFilterOp::Lt => Operator::Lt,
        LabelFilterOp::Lte => Operator::LtEq,
        op => {
            return Err(DataFusionError::Plan(format!(
                "label filter on {:?}: {op:?} needs a string on the right",
                filter.label
            )));
        }
    };

    when(value.is_null(), lit(false))
        .when(parsed.clone().is_null(), lit(true))
        .otherwise(binary_expr(parsed, op, literal))
}

/// Plans `sum by (level) (count_over_time(…[5m]))` and the other vector
/// operators.
///
/// Two aggregates, because that is what the question is: the inner one gives a
/// sample per *series*, the outer one combines those samples across series. Only
/// `sum` would survive collapsing them into one — a sum of counts is a count of
/// the union, but an average of counts is not.
///
/// The inner series key is the canonical label set, so labels a parser stage
/// extracted are part of the series identity, as they are in Loki.
fn plan_vector_aggregation(
    catalog: &Catalog,
    aggregation: &VectorAggregation,
    query: &Query,
) -> Result<LogicalPlan> {
    // Three of the five need no per-series rows at all, so they group by the
    // wanted labels directly rather than materialising a group per distinct
    // label set — which, after `| logfmt`, is very nearly a group per line.
    match aggregation.op {
        // A sum of per-series counts is the count of their union, and the same
        // holds for the byte sums and for both rates, which are those sums over
        // a constant.
        VectorOp::Sum => {
            return plan_range_samples(
                catalog,
                &aggregation.inner,
                query,
                GroupBy::Grouping(aggregation.grouping.as_ref()),
            );
        }
        // `avg` and `count` need to know *how many* series there are, which a
        // distinct count of their fingerprints answers without keeping the sets.
        VectorOp::Avg | VectorOp::Count => {
            return plan_counted_series(catalog, aggregation, query);
        }
        // An extreme of per-series values cannot be derived from aggregates over
        // lines, so those keep the two aggregates below.
        VectorOp::Min | VectorOp::Max => {}
    }

    let (start, end) = range_window(&aggregation.inner, query)?;
    let value = range_value(&aggregation.inner);
    let sample = range_sample(&aggregation.inner, col(VALUE));

    // No shredding: the series key is the whole label set.
    let builder = log_builder(catalog, &aggregation.inner.query, None)?;
    let series = series_labels(builder.schema());

    // Per series, inside the window.
    let samples = builder
        .filter(
            col(TIMESTAMP)
                .gt(instant(start))
                .and(col(TIMESTAMP).lt_eq(instant(end))),
        )?
        .aggregate(vec![series.alias(LABELS)], vec![value.alias(VALUE)])?
        .project(vec![col(LABELS), sample.alias(VALUE)])?;

    // Then across them, keyed on what the grouping asks for — read off the label
    // set the inner aggregate produced.
    let group = regrouping_keys(aggregation.grouping.as_ref());

    let combined = match aggregation.op {
        VectorOp::Sum => sum(col(VALUE)),
        VectorOp::Avg => avg(col(VALUE)),
        VectorOp::Min => min(col(VALUE)),
        VectorOp::Max => max(col(VALUE)),
        // `count` counts series, not lines: the rows here are already one per
        // series.
        VectorOp::Count => count(lit(1)),
    };

    samples
        .aggregate(group.clone(), vec![combined.alias(VALUE)])?
        .project(
            group
                .iter()
                .map(|key| col(key.schema_name().to_string()))
                .chain([instant(end).alias(TIMESTAMP), col(VALUE)])
                .collect::<Vec<_>>(),
        )?
        .build()
}

/// Plans `avg by (…)` and `count by (…)` as a single aggregate.
///
/// Both want the number of series in each group, which a distinct count of
/// `labels_fingerprint` gives for the price of a `u64` per series rather than a
/// group key per series:
///
/// - `count` *is* that number;
/// - `avg` is the group's total over it, because the mean of the series' samples
///   is their sum divided by how many there are.
fn plan_counted_series(
    catalog: &Catalog,
    aggregation: &VectorAggregation,
    query: &Query,
) -> Result<LogicalPlan> {
    let (start, end) = range_window(&aggregation.inner, query)?;

    // No shredding: counting series needs every label, not the grouped ones.
    let builder = log_builder(catalog, &aggregation.inner.query, None)?;
    let schema = Arc::new(builder.schema().as_ref().clone());

    let group = grouping_keys(aggregation.grouping.as_ref(), &schema);
    let series = count_distinct(labels_fingerprint().call(vec![series_labels(&schema)]));

    let aggregates = match aggregation.op {
        VectorOp::Count => vec![series.alias(VALUE)],
        _ => vec![
            range_value(&aggregation.inner).alias(VALUE),
            series.alias(SERIES),
        ],
    };

    // `count` answers in series, so it is not a rate even when the inner
    // aggregation is one. An average of rates is still a rate.
    let sample = match aggregation.op {
        VectorOp::Count => col(VALUE),
        // Cast first: both sides are integers, and integer division would make
        // an average of 3 and 1 come out as 2.
        _ => range_sample(
            &aggregation.inner,
            cast(col(VALUE), DataType::Float64) / cast(col(SERIES), DataType::Float64),
        ),
    };

    builder
        .filter(
            col(TIMESTAMP)
                .gt(instant(start))
                .and(col(TIMESTAMP).lt_eq(instant(end))),
        )?
        .aggregate(group.clone(), aggregates)?
        .project(
            group
                .iter()
                .map(|label| col(label.schema_name().to_string()))
                .chain([instant(end).alias(TIMESTAMP), sample.alias(VALUE)])
                .collect::<Vec<_>>(),
        )?
        .build()
}

/// ANDs the matchers together, as Loki does. `None` for `{}`, which selects
/// everything rather than nothing.
fn selector_predicate(selector: &Selector, schema: &DFSchema) -> Result<Option<DfExpr>> {
    selector
        .matchers
        .iter()
        .try_fold(None, |acc: Option<DfExpr>, matcher| {
            let next = matcher_predicate(matcher, schema)?;
            Ok(Some(match acc {
                Some(predicate) => predicate.and(next),
                None => next,
            }))
        })
}

/// A selector runs before any pipeline stage, so the only labels it can match on
/// are the ones the catalog itself carries. An unknown name is a mistake worth
/// reporting rather than a matcher that silently selects nothing.
fn matcher_predicate(matcher: &Matcher, schema: &DFSchema) -> Result<DfExpr> {
    if !is_label_column(&matcher.name, schema) {
        let available: Vec<String> = label_columns(schema)
            .iter()
            .map(|label| label.to_string())
            .collect();
        return Err(DataFusionError::Plan(format!(
            "label {:?}: this source has no such label, only {}",
            matcher.name,
            available.join(", ")
        )));
    }

    let column = col(&matcher.name);
    let value = lit(matcher.value.clone());

    Ok(match matcher.op {
        MatchOp::Eq => column.eq(value),
        MatchOp::Neq => column.not_eq(value),
        MatchOp::Re => binary_expr(
            column,
            Operator::RegexMatch,
            lit(format!("^(?:{})$", matcher.value)),
        ),
        MatchOp::Nre => binary_expr(
            column,
            Operator::RegexNotMatch,
            lit(format!("^(?:{})$", matcher.value)),
        ),
    })
}

/// A line filter tests the raw line, so every variant reads the `line` column.
fn line_predicate(filter: &LineFilter) -> DfExpr {
    let column = col(LINE);
    let value = lit(filter.value.clone());

    match filter.op {
        // `|=` and `!=` are substring tests, not equality.
        LineFilterOp::Contains => contains(column, value),
        LineFilterOp::NotContains => not(contains(column, value)),
        // Loki does not anchor line filter regexes: "the `|~` and `!~` regex
        // operators are not fully anchored". `RegexMatch` is unanchored too, so
        // this maps across directly — unlike the label matcher case above.
        LineFilterOp::Re => binary_expr(column, Operator::RegexMatch, value),
        LineFilterOp::Nre => binary_expr(column, Operator::RegexNotMatch, value),
    }
}
