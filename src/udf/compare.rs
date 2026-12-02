//! Comparing a label against a number, a duration or a byte size.
//!
//! The kind and the comparison are the *function*, not arguments to it, so the
//! optimizer cannot conflate `>=` with `<` — and a plan still says which it is.

use std::cmp::Ordering;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanBuilder};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

use crate::units::{parse_bytes, parse_duration};

/// `label_<kind>_<op>(text, value) -> Boolean`.
///
/// Reads a label's text as a number, a duration or a byte size and compares it.
/// Finding the label is somebody else's job — a column reference, `label_value`
/// or `logfmt_field`, whichever the pipeline left it in — so this knows about
/// one thing.
///
/// One call rather than the `CASE` this replaces, because the optimizer rewrites
/// that `CASE` into boolean logic and duplicates the value expression — three
/// parses per row where the label's text is anything but a plain column read.
///
/// The kind and the comparison are the *function*, not arguments to it: the
/// planner knows both, and a UDF's identity includes its fields, so the
/// optimizer treats `>=` and `<` as different functions and cannot conflate
/// them. They appear in the name so a plan still says what it is doing.
///
/// Loki's semantics, all three cases:
///
/// - the label is **missing**: `false`, the line is dropped;
/// - present but **unparseable**: `true`, the line is kept and Loki tags it
///   `__error__`, which we have nowhere to put;
/// - otherwise: compared.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct LabelCompare {
    signature: Signature,
    name: String,
    kind: Kind,
    compare: Compare,
}

/// How to read a label's text before comparing it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Kind {
    Number,
    Duration,
    Bytes,
}

impl Kind {
    fn as_str(self) -> &'static str {
        match self {
            Kind::Number => "number",
            Kind::Duration => "duration",
            Kind::Bytes => "bytes",
        }
    }

    /// The label's text as a number on the same scale as the literal: seconds
    /// for a duration, bytes for a size.
    fn read(self, text: &str) -> Option<f64> {
        match self {
            Kind::Number => text.parse().ok(),
            Kind::Duration => parse_duration(text).map(|d| d.as_secs_f64()),
            Kind::Bytes => parse_bytes(text).map(|b| b as f64),
        }
    }
}

/// Which comparison to make. A narrowed `LabelFilterOp`: the orderings are the
/// only operators that reach here, the string ones having been handled above.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Compare {
    Eq,
    Neq,
    Gt,
    Gte,
    Lt,
    Lte,
}

impl Compare {
    fn as_str(self) -> &'static str {
        match self {
            Compare::Eq => "eq",
            Compare::Neq => "ne",
            Compare::Gt => "gt",
            Compare::Gte => "ge",
            Compare::Lt => "lt",
            Compare::Lte => "le",
        }
    }

    /// Whether an ordering satisfies this comparison. `None` — which only a NaN
    /// produces — satisfies nothing, as it does in Go.
    fn satisfied_by(self, ordering: Option<Ordering>) -> bool {
        matches!(
            (self, ordering),
            (Compare::Eq, Some(Ordering::Equal))
                | (Compare::Neq, Some(Ordering::Less | Ordering::Greater))
                | (Compare::Gt, Some(Ordering::Greater))
                | (Compare::Gte, Some(Ordering::Greater | Ordering::Equal))
                | (Compare::Lt, Some(Ordering::Less))
                | (Compare::Lte, Some(Ordering::Less | Ordering::Equal))
        )
    }
}

impl LabelCompare {
    pub fn new(kind: Kind, compare: Compare) -> Self {
        Self {
            // The value arrives as `f64` whatever the kind: seconds for a
            // duration, bytes for a size.
            signature: Signature::exact(
                vec![DataType::Utf8View, DataType::Float64],
                Volatility::Immutable,
            ),
            name: format!("label_{}_{}", kind.as_str(), compare.as_str()),
            kind,
            compare,
        }
    }
}

pub fn label_compare(kind: Kind, compare: Compare) -> ScalarUDF {
    ScalarUDF::from(LabelCompare::new(kind, compare))
}

impl ScalarUDFImpl for LabelCompare {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ColumnarValue::Scalar(ScalarValue::Float64(Some(literal))) = &args.args[1] else {
            return Err(DataFusionError::Internal(
                "a label filter's value must be a number literal".into(),
            ));
        };

        let values = args.args[0].to_array(args.number_rows)?;
        let values = values.as_string_view();

        let mut kept = BooleanBuilder::with_capacity(args.number_rows);
        for row in 0..args.number_rows {
            kept.append_value(match values.is_null(row) {
                // Missing: dropped.
                true => false,
                false => match self.kind.read(values.value(row)) {
                    // Present but unreadable: kept, as Loki keeps it.
                    None => true,
                    Some(value) => self.compare.satisfied_by(value.partial_cmp(literal)),
                },
            });
        }

        Ok(ColumnarValue::Array(Arc::new(kept.finish()) as ArrayRef))
    }
}
