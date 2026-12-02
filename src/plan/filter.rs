//! Selectors, line filters and label filters, as predicates.
//!
//! Loki's semantics are not uniform across them, and the differences are
//! deliberate — a missing label reads as `""` for a string filter but drops the
//! line for a typed one. Each function says which rule it implements.

use datafusion::arrow::datatypes::DataType;
use datafusion::common::DFSchema;
use datafusion::error::{DataFusionError, Result};
use datafusion::functions::expr_fn::{coalesce, contains};
use datafusion::logical_expr::{
    Expr as DfExpr, ExprSchemable, Operator, binary_expr, col, lit, not, try_cast, when,
};

use crate::parser::{
    LabelFilter, LabelFilterOp, LabelValue, LineFilter, LineFilterOp, MatchOp, Matcher, Selector,
};
use crate::table::LINE;
use crate::udf::{Compare, Kind, label_compare};

use super::pipeline::{Labels, is_label_column, label_columns, label_expr};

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
pub(super) fn label_predicate(
    filter: &LabelFilter,
    schema: &DFSchema,
    catalog_schema: &DFSchema,
    labels: Labels,
) -> Result<DfExpr> {
    let value = label_expr(&filter.label, schema, labels);

    if let LabelValue::String(text) = &filter.value {
        return string_label_predicate(value, filter, text);
    }

    // A plain number against a label the catalog materialises as one is the only
    // typed filter the engine can answer with its own kernels: the comparison is
    // vectorised, and a source may even push it down.
    //
    // Everything else needs the label *read* — parsed out of a line, looked up
    // in `labels`, or parsed as a duration or a byte size — and the comparison
    // does that itself, in one call. The `CASE` below cannot: the optimizer
    // rewrites it into boolean logic and duplicates the value expression, so the
    // label would be read three times per row.
    let numeric_column = is_label_column(&filter.label, catalog_schema)
        && value
            .get_type(catalog_schema)
            .is_ok_and(|data_type| data_type.is_numeric());

    match (&filter.value, numeric_column) {
        (LabelValue::Number(number), true) => numeric_label_predicate(value, filter, lit(*number)),
        _ => compare_label(filter, value),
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

/// The three-way outcome a typed filter has, over a column the engine can read
/// without parsing: `value` tells absent from present, the cast tells a number
/// from something that is not one.
///
/// Duplicating `value` is what the `CASE` costs, which is why only a column
/// comes here — a column reference duplicates for free.
fn numeric_label_predicate(value: DfExpr, filter: &LabelFilter, literal: DfExpr) -> Result<DfExpr> {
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

    let parsed = try_cast(value.clone(), DataType::Float64);

    when(value.is_null(), lit(false))
        .when(parsed.clone().is_null(), lit(true))
        .otherwise(binary_expr(parsed, op, literal))
}

/// ANDs the matchers together, as Loki does. `None` for `{}`, which selects
/// everything rather than nothing.
pub(super) fn selector_predicate(selector: &Selector, schema: &DFSchema) -> Result<Option<DfExpr>> {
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
pub(super) fn line_predicate(filter: &LineFilter) -> DfExpr {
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
