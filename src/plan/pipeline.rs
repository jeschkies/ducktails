//! What a label *is*, and the stages that produce one.
//!
//! A label lives in one of three places — a column the catalog materialises, the
//! `labels` list a parser stage wrote, or the line itself — and `label_expr` is
//! the single place that decides which. `log_builder` plans the scan, the
//! selector and the pipeline on top of it.

use std::sync::Arc;

use datafusion::common::DFSchema;
use datafusion::error::Result;
use datafusion::functions::core::expr_fn::{get_field, named_struct};
use datafusion::functions_nested::expr_fn::array_concat;
use datafusion::logical_expr::{Expr as DfExpr, LogicalPlanBuilder, col, lit};
use datafusion::scalar::ScalarValue;

use crate::catalog::Catalog;
use crate::parser::{Grouping, LogQuery, Stage};
use crate::table::{LABELS, LINE, TIMESTAMP, is_label, labels_type};
use crate::udf::{
    keep_first, label_value, labels_without, logfmt_field, logfmt_parse, series_hash,
};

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

/// Where a series' hash lives while it is the grouping key.
pub(super) const SERIES_KEY: &str = "series_key";

/// Where the labels travel while it is.
const SERIES_CARRY: &str = "series_carry";

/// A series identified by a hash of its labels, rather than by naming them.
///
/// Grouping on a label *set* — everything a row carries, or everything but a few
/// — would need that set built for every row, sorted, and hashed whole by the
/// aggregate. This is the other way round: the key is a 128-bit hash straight
/// off the columns and the list, and the labels ride along in one struct that
/// holds the arrays as they are. `keep_first` keeps one row's struct for
/// each group, and `unpack` turns it back into columns once per series.
///
/// The struct, not a column per label, because an aggregate over a dictionary
/// column has no fast path in DataFusion; `keep_first` takes the struct whole.
pub(super) struct Series {
    /// The stream labels carried, which is every label column but the excluded.
    columns: Vec<String>,
    exclude: Vec<String>,
    /// Whether the `labels` list is part of the identity. A catalog that fills it
    /// per entry (Loki's structured metadata) says it is; a catalog whose labels
    /// are all columns has nothing in it a series should be keyed on.
    list: bool,
    hash: DfExpr,
    carry: DfExpr,
}

impl Series {
    /// Every label `schema` carries, less `exclude` — which is what `without (…)`
    /// groups by, and with nothing excluded a series' whole identity.
    pub(super) fn new(schema: &DFSchema, exclude: &[String]) -> Self {
        Self::build(schema, exclude, true)
    }

    /// The catalog's label columns alone: the series key of a catalog whose
    /// labels are columns, where the `labels` list holds only what a parser
    /// stage wrote and is no part of a stream's identity.
    pub(super) fn of_columns(schema: &DFSchema) -> Self {
        Self::build(schema, &[], false)
    }

    fn build(schema: &DFSchema, exclude: &[String], list: bool) -> Self {
        let columns: Vec<String> = label_columns(schema)
            .iter()
            .map(|label| label.schema_name().to_string())
            .filter(|name| !exclude.contains(name))
            .collect();

        // An empty list hashes as nothing, so the same hash function serves both.
        let none = || lit(ScalarValue::try_from(&labels_type()).expect("a list has a null"));
        let mut hash = vec![if list { col(LABELS) } else { none() }];
        let mut carry = Vec::new();
        if list {
            carry.extend([lit(LABELS), col(LABELS)]);
        }
        for name in &columns {
            hash.push(lit(name.clone()));
            hash.push(col(name));
            carry.push(lit(name.clone()));
            carry.push(col(name));
        }

        Self {
            columns,
            exclude: exclude.to_vec(),
            list,
            hash: series_hash(exclude.to_vec()).call(hash),
            carry: named_struct(carry),
        }
    }

    /// The grouping key, as a column once it has been computed.
    pub(super) fn hash(&self) -> DfExpr {
        self.hash.clone()
    }

    /// What to compute alongside the key, where the aggregate cannot see the
    /// pipeline's columns any more.
    pub(super) fn before(&self) -> Vec<DfExpr> {
        vec![
            self.hash.clone().alias(SERIES_KEY),
            self.carry.clone().alias(SERIES_CARRY),
        ]
    }

    /// The group-by columns of an aggregate that follows `before`.
    pub(super) fn keys() -> Vec<DfExpr> {
        vec![col(SERIES_KEY)]
    }

    /// The aggregate that keeps a series' labels: the key says which rows are one
    /// series, so any of them has the labels.
    pub(super) fn keep(&self, carried: bool) -> DfExpr {
        let source = match carried {
            true => col(SERIES_CARRY),
            false => self.carry.clone(),
        };
        keep_first().call(vec![source]).alias(SERIES_CARRY)
    }

    /// The label columns and the `labels` list, read back out of what `keep`
    /// kept — the shape every consumer of a series already expects.
    pub(super) fn unpack(&self) -> Vec<DfExpr> {
        let mut columns: Vec<DfExpr> = self
            .columns
            .iter()
            .map(|name| get_field(col(SERIES_CARRY), name.as_str()).alias(name))
            .collect();

        if !self.list {
            columns.push(
                lit(ScalarValue::try_from(&labels_type()).expect("a list has a null"))
                    .alias(LABELS),
            );
            return columns;
        }

        let list = get_field(col(SERIES_CARRY), LABELS);
        columns.push(match self.exclude.is_empty() {
            true => list.alias(LABELS),
            false => labels_without()
                .call(
                    [list]
                        .into_iter()
                        .chain(self.exclude.iter().map(|name| lit(name.clone())))
                        .collect(),
                )
                .alias(LABELS),
        });
        columns
    }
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
