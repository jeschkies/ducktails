//! Range and vector aggregations: samples over a window, and samples across
//! series.
//!
//! The two shapes an answer takes — one sample per series at an instant, or a
//! series of samples at every step — come out of the same aggregate, which is
//! why the step grid lives here beside the window.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::{DFSchema, UnnestOptions};
use datafusion::error::{DataFusionError, Result};
use datafusion::functions::expr_fn::{greatest, least, octet_length};
use datafusion::functions_aggregate::expr_fn::{avg, count, count_distinct, max, min, sum};
use datafusion::functions_nested::expr_fn::gen_series;
use datafusion::logical_expr::{Expr as DfExpr, LogicalPlan, cast, col, lit};

use crate::catalog::Catalog;
use crate::parser::{Grouping, RangeAggregation, RangeOp, VectorAggregation, VectorOp};
use crate::query::Query;
use crate::table::{LINE, TIMESTAMP, VALUE};

use super::pipeline::{
    Labels, SERIES_KEY, Series, catalog_schema, label_expr, log_builder, shredded_labels,
};
use super::{MAX_POINTS, instant};

/// How many series a group holds, which `avg` divides by.
const SERIES: &str = "series";

/// The instants a row falls within, and one of them once unnested.
const INSTANTS: &str = "instants";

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

/// What a grouping keys on.
enum Keys {
    /// Labels named by `by (…)`, or the catalog's own: each is a column of the
    /// result and reads like any other.
    Columns(Vec<DfExpr>),
    /// A label *set* — what `without (…)` leaves, or everything a row carries —
    /// which cannot be named, so it is hashed and the labels carried alongside.
    Hashed(Box<Series>),
}

impl Keys {
    /// The group-by expressions of an aggregate over rows that have the labels.
    fn group(&self) -> Vec<DfExpr> {
        match self {
            Keys::Columns(columns) => columns.clone(),
            Keys::Hashed(series) => vec![series.hash().alias(SERIES_KEY)],
        }
    }

    /// What such an aggregate keeps besides the key, so the labels survive it.
    fn kept(&self) -> Vec<DfExpr> {
        match self {
            Keys::Columns(_) => Vec::new(),
            Keys::Hashed(series) => vec![series.keep(false)],
        }
    }

    /// The label columns of the aggregate's result.
    fn output(&self) -> Vec<DfExpr> {
        match self {
            Keys::Columns(columns) => columns
                .iter()
                .map(|label| col(label.schema_name().to_string()))
                .collect(),
            Keys::Hashed(series) => series.unpack(),
        }
    }

    /// As `group`, for a query that has to evaluate the keys *before* an unnest
    /// and group on them after it.
    fn before(&self) -> Vec<DfExpr> {
        match self {
            Keys::Columns(columns) => columns
                .iter()
                .map(|label| label.clone().alias(label.schema_name().to_string()))
                .collect(),
            Keys::Hashed(series) => series.before(),
        }
    }

    /// The group-by columns once `before` has been computed.
    fn after(&self) -> Vec<DfExpr> {
        match self {
            Keys::Columns(columns) => columns
                .iter()
                .map(|label| col(label.schema_name().to_string()))
                .collect(),
            Keys::Hashed(_) => Series::keys(),
        }
    }

    /// As `kept`, once `before` has been computed.
    fn kept_after(&self) -> Vec<DfExpr> {
        match self {
            Keys::Columns(_) => Vec::new(),
            Keys::Hashed(series) => vec![series.keep(true)],
        }
    }
}

/// The keys a grouping asks for, read off `schema`.
///
/// `by (…)` names its labels, so each becomes a column of its own. `without (…)`
/// cannot: which labels remain depends on the data, so the key is a hash of the
/// set with those names removed, and the labels are carried to be rendered.
///
/// `schema` is the pipeline's, or — to group again over an aggregate's result —
/// that result's: the same rules read the same columns.
fn grouping_keys(grouping: Option<&Grouping>, schema: &DFSchema) -> Keys {
    match grouping {
        Some(Grouping::By(names)) => Keys::Columns(
            names
                .iter()
                .map(|name| label_expr(name, schema, Labels::Set).alias(name))
                .collect(),
        ),
        Some(Grouping::Without(names)) => Keys::Hashed(Box::new(Series::new(schema, names))),
        // No grouping collapses everything into one series.
        None => Keys::Columns(Vec::new()),
    }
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
    let series = match group_by {
        // Every label the row carries, where the catalog carries some: Loki's
        // structured metadata is part of a stream's identity, so an ungrouped
        // `count_over_time` fans out per trace id exactly as it does there.
        GroupBy::CatalogLabels if catalog.provides_labels() => {
            Keys::Hashed(Box::new(Series::new(&schema, &[])))
        }
        // Otherwise the catalog's own labels, not the pipeline's: a shredded
        // column is a column like any other, and taking it as part of the series
        // key would make `count_over_time({} | logfmt | level="error" [5m])` key
        // on `level` only because the filter mentioned it.
        GroupBy::CatalogLabels => Keys::Hashed(Box::new(Series::of_columns(&catalog_schema))),
        GroupBy::Grouping(grouping) => grouping_keys(grouping, &schema),
    };

    // A range query keys on the instant as well as the series, so the same
    // aggregate answers both shapes — it just gains a column.
    if let Some(grid) = grid(query)? {
        let range = i64::try_from(aggregation.range.as_nanos()).map_err(|_| {
            DataFusionError::Plan(format!("a range of {:?} is too long", aggregation.range))
        })?;

        // The keys are evaluated once here, because the aggregate below groups
        // by the *unnested* rows and cannot see the pipeline's columns any more.
        let keys = series.after();

        return builder
            // Anything too old to reach the first instant, or newer than the
            // last, belongs to no window at all.
            .filter(
                col(TIMESTAMP)
                    .gt(instant(grid.start - range))
                    .and(col(TIMESTAMP).lt_eq(instant(grid.last))),
            )?
            .project(
                series
                    .before()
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
                [value.alias(VALUE)]
                    .into_iter()
                    .chain(series.kept_after())
                    .collect::<Vec<_>>(),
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
                series
                    .output()
                    .into_iter()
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
        .aggregate(
            series.group(),
            [value.alias(VALUE)]
                .into_iter()
                .chain(series.kept())
                .collect::<Vec<_>>(),
        )?
        .project(
            series
                .output()
                .into_iter()
                .chain([instant(end).alias(TIMESTAMP), sample.alias(VALUE)])
                .collect::<Vec<_>>(),
        )?
        .build()
}

pub(super) fn plan_range_aggregation(
    catalog: &Catalog,
    aggregation: &RangeAggregation,
    query: &Query,
) -> Result<LogicalPlan> {
    plan_range_samples(catalog, aggregation, query, GroupBy::CatalogLabels)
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
pub(super) fn plan_vector_aggregation(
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
    let series = Keys::Hashed(Box::new(Series::new(builder.schema(), &[])));

    // Per series, inside the window.
    let samples = builder
        .filter(
            col(TIMESTAMP)
                .gt(instant(start))
                .and(col(TIMESTAMP).lt_eq(instant(end))),
        )?
        .aggregate(
            series.group(),
            [value.alias(VALUE)]
                .into_iter()
                .chain(series.kept())
                .collect::<Vec<_>>(),
        )?
        .project(
            series
                .output()
                .into_iter()
                .chain([sample.alias(VALUE)])
                .collect::<Vec<_>>(),
        )?;

    // Then across them, keyed on what the grouping asks for — read off the
    // columns the inner aggregate produced, which carry the series' labels.
    let group = grouping_keys(aggregation.grouping.as_ref(), samples.schema());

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
        .aggregate(
            group.group(),
            [combined.alias(VALUE)]
                .into_iter()
                .chain(group.kept())
                .collect::<Vec<_>>(),
        )?
        .project(
            group
                .output()
                .into_iter()
                .chain([instant(end).alias(TIMESTAMP), col(VALUE)])
                .collect::<Vec<_>>(),
        )?
        .build()
}

/// Plans `avg by (…)` and `count by (…)` as a single aggregate.
///
/// Both want the number of series in each group, which a distinct count of
/// `series_hash` gives for the price of 16 bytes per series rather than a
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
    let series = count_distinct(Series::new(&schema, &[]).hash());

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
        .aggregate(
            group.group(),
            aggregates
                .into_iter()
                .chain(group.kept())
                .collect::<Vec<_>>(),
        )?
        .project(
            group
                .output()
                .into_iter()
                .chain([instant(end).alias(TIMESTAMP), sample.alias(VALUE)])
                .collect::<Vec<_>>(),
        )?
        .build()
}
