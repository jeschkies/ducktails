//! What a label *is*, and the stages that produce one.
//!
//! A label lives in one of three places — a column the catalog materialises, the
//! `labels` list a parser stage wrote, or the line itself — and `label_expr` is
//! the single place that decides which. `log_builder` plans the scan, the
//! selector and the pipeline on top of it.

use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::DFSchema;
use datafusion::error::Result;
use datafusion::functions_nested::expr_fn::array_concat;
use datafusion::logical_expr::{Expr as DfExpr, LogicalPlanBuilder, cast, col, lit};

use crate::catalog::Catalog;
use crate::parser::{Grouping, LogQuery, Stage};
use crate::table::{LABELS, LINE, TIMESTAMP, is_label};
use crate::udf::{label_set, label_value, logfmt_field, logfmt_parse};

use super::filter::{label_predicate, line_predicate, selector_predicate};

/// Everything a metric query shares with a log query: the scan, the selector and
/// the pipeline. Hands back the builder so an aggregation can keep building.
///
/// `shred` decides what a parser stage produces — see `shredded_labels`. `None`
/// builds the whole label set; `Some(names)` gives those labels columns of their
/// own and builds nothing else.
pub(super) fn log_builder(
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
                if !catalog.provides_labels() {
                    labels = Labels::Line;
                }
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
pub(super) enum Labels {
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
pub(super) fn shredded_labels(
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
pub(super) fn catalog_schema(catalog: &Catalog) -> Result<Arc<DFSchema>> {
    Ok(Arc::new(catalog.scan()?.schema().as_ref().clone()))
}

/// What every projection in the pipeline carries through unchanged.
fn kept_columns(catalog_schema: &DFSchema) -> Vec<DfExpr> {
    [col(TIMESTAMP), col(LINE), col(LABELS)]
        .into_iter()
        .chain(label_columns(catalog_schema))
        .collect()
}

/// A row's series identity: every label it carries, in canonical form.
///
/// One expression covering both places a label can live, so everything above it
/// — grouping, output — sees a single label set rather than a column here and a
/// list entry there.
pub(super) fn series_labels(schema: &DFSchema) -> DfExpr {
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

/// The label columns of `schema`, in schema order.
///
/// These are a catalog's stream labels — the series key of a metric query, and
/// the labels a selector can match on.
pub(super) fn label_columns(schema: &DFSchema) -> Vec<DfExpr> {
    schema
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .filter(|name| is_label(name))
        .map(col)
        .collect()
}

pub(super) fn is_label_column(name: &str, schema: &DFSchema) -> bool {
    is_label(name) && schema.has_column_with_unqualified_name(name)
}

/// A label is a column when the catalog materialises it, and an entry in the
/// `labels` list otherwise.
///
/// The column form is the one worth having: it sits in a `Filter` above the
/// scan, so a source can push it down. A `label_value` call is opaque by
/// comparison and can only run once rows exist.
pub(super) fn label_expr(name: &str, schema: &DFSchema, labels: Labels) -> DfExpr {
    if is_label_column(name, schema) {
        return col(name);
    }

    match labels {
        Labels::Set => label_value().call(vec![col(LABELS), lit(name)]),
        Labels::Line => logfmt_field().call(vec![col(LINE), lit(name)]),
    }
}
