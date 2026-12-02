//! The UDFs that read and rewrite a `labels` list.
//!
//! A parser stage writes `List<Struct<key, value>>`; these read one value out of
//! it, canonicalise a row's whole label set, reduce that set to a fingerprint,
//! and drop the names a `without (…)` grouping excludes.

use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, ListBuilder, StringViewBuilder, StructBuilder, UInt32Builder,
    UInt64Builder,
};
use datafusion::arrow::compute::take;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

use crate::table::{label_fields, labels_type};

/// `label_value(labels, name) -> Utf8View`.
///
/// The value `name` holds in a `labels` column, or NULL when the row carries no
/// such label. The NULL is the point: a label filter has to tell "absent" from
/// "present", because Loki treats the two differently — and differently again
/// depending on the filter's type.
///
/// The *last* match wins. A parser stage appends to `labels` rather than
/// replacing it, and one logfmt line may repeat a key; Loki resolves both by
/// overwriting, so the newest entry is the live one.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct LabelValue {
    signature: Signature,
}

impl LabelValue {
    pub fn new() -> Self {
        Self {
            signature: Signature::exact(vec![labels_type(), DataType::Utf8], Volatility::Immutable),
        }
    }
}

impl Default for LabelValue {
    fn default() -> Self {
        Self::new()
    }
}

pub fn label_value() -> ScalarUDF {
    ScalarUDF::from(LabelValue::new())
}

impl ScalarUDFImpl for LabelValue {
    fn name(&self) -> &str {
        "label_value"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        // The `value` field of `labels`, so a looked-up value keeps viewing the
        // line it was parsed out of.
        Ok(DataType::Utf8View)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ColumnarValue::Scalar(ScalarValue::Utf8(Some(name))) = &args.args[1] else {
            return Err(DataFusionError::NotImplemented(
                "label_value: the label name must be a string literal".to_string(),
            ));
        };

        let labels = args.args[0].to_array(args.number_rows)?;
        let labels = labels.as_list::<i32>();
        let entries = labels.values().as_struct();
        let keys = entries.column(0).as_string_view();
        // Index into `entries` directly: a sliced list still offsets into the
        // whole child array.
        let offsets = labels.value_offsets();

        let mut matches = UInt32Builder::with_capacity(labels.len());
        for row in 0..labels.len() {
            if labels.is_null(row) {
                matches.append_null();
                continue;
            }

            let pairs = offsets[row] as usize..offsets[row + 1] as usize;
            // `rev`, because the last match is the live one — see above.
            match pairs.rev().find(|&i| keys.value(i) == name.as_str()) {
                Some(i) => matches.append_value(i as u32),
                None => matches.append_null(),
            }
        }

        // `take` copies views and clones blocks, not bytes, so the result still
        // points into the line.
        Ok(ColumnarValue::Array(take(
            entries.column(1).as_ref(),
            &matches.finish(),
            None,
        )?))
    }
}

/// `label_set(labels, name, value, …) -> List<Struct<key, value>>`.
///
/// A row's label set in canonical form: the labels a parser stage extracted,
/// plus the catalog's own label columns given as `name, value` pairs, sorted by
/// key with one entry per key.
///
/// Canonical because it is a *grouping key*. Two rows carrying the same labels
/// in a different order are the same series, and logfmt yields them in whatever
/// order the line had.
///
/// The column pairs come last, so a collision resolves in their favour: a stream
/// label outranks an extracted one, as it does in Loki. (Loki keeps the loser as
/// `name_extracted`; we drop it, which is the same gap `plan.rs` already notes.)
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct LabelSet {
    signature: Signature,
}

impl LabelSet {
    pub fn new() -> Self {
        Self {
            // Variadic, because the number of label columns is the catalog's
            // business. The planner casts each value to `Utf8View` first, so
            // this does not have to coerce.
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

impl Default for LabelSet {
    fn default() -> Self {
        Self::new()
    }
}

pub fn label_set() -> ScalarUDF {
    ScalarUDF::from(LabelSet::new())
}

impl ScalarUDFImpl for LabelSet {
    fn name(&self) -> &str {
        "label_set"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(labels_type())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let rows = args.number_rows;
        let (labels, columns) = args.args.split_first().ok_or_else(|| {
            DataFusionError::Internal("label_set needs at least a labels column".into())
        })?;

        let extracted = labels.to_array(rows)?;
        let extracted = extracted.as_list::<i32>();
        let entries = extracted.values().as_struct();
        let keys = entries.column(0).as_string_view();
        let values = entries.column(1).as_string_view();
        let offsets = extracted.value_offsets();

        // Each pair of trailing arguments is one column's name and value. The
        // name is a literal — a column cannot be named per row — so it stays a
        // scalar rather than being expanded to an array.
        if columns.len() % 2 != 0 {
            return Err(DataFusionError::Internal(
                "label_set takes a name and a value per column".into(),
            ));
        }
        let columns = columns
            .as_chunks::<2>()
            .0
            .iter()
            .map(|pair| match &pair[0] {
                ColumnarValue::Scalar(ScalarValue::Utf8(Some(name))) => {
                    Ok((name.as_str(), pair[1].to_array(rows)?))
                }
                _ => Err(DataFusionError::NotImplemented(
                    "label_set: a label name must be a string literal".to_string(),
                )),
            })
            .collect::<Result<Vec<_>>>()?;

        let mut labels = ListBuilder::new(StructBuilder::from_fields(label_fields(), rows));
        let mut row_labels: Vec<(&str, &str)> = Vec::new();

        for row in 0..rows {
            row_labels.clear();

            if !extracted.is_null(row) {
                for i in offsets[row] as usize..offsets[row + 1] as usize {
                    if !values.is_null(i) {
                        row_labels.push((keys.value(i), values.value(i)));
                    }
                }
            }
            for (name, value) in &columns {
                let value = value.as_string_view();
                if !value.is_null(row) {
                    row_labels.push((*name, value.value(row)));
                }
            }

            // Stable, so the last entry for a key stays last — and the entry
            // kept is the last of each run.
            row_labels.sort_by_key(|(key, _)| *key);

            let entries = labels.values();
            for (i, (key, value)) in row_labels.iter().enumerate() {
                let last_of_key = row_labels.get(i + 1).is_none_or(|(next, _)| next != key);
                if !last_of_key {
                    continue;
                }
                entries
                    .field_builder::<StringViewBuilder>(0)
                    .expect("field 0 is Utf8View")
                    .append_value(key);
                entries
                    .field_builder::<StringViewBuilder>(1)
                    .expect("field 1 is Utf8View")
                    .append_value(value);
                entries.append(true);
            }
            labels.append(true);
        }

        Ok(ColumnarValue::Array(Arc::new(labels.finish()) as ArrayRef))
    }
}

/// `labels_fingerprint(labels) -> UInt64`.
///
/// A 64-bit identity for a label set, for counting *how many* series there are
/// without keeping the sets themselves. Loki identifies a stream the same way.
///
/// Equal fingerprints mean equal label sets up to a collision, which over the
/// thousands of series a query sees is vanishingly unlikely — and the cost of
/// one would be a slightly wrong count, not a wrong set of lines.
///
/// Expects the canonical form from `label_set`: this hashes the entries in the
/// order they arrive, so two orderings of the same labels would hash apart.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct LabelsFingerprint {
    signature: Signature,
}

impl LabelsFingerprint {
    pub fn new() -> Self {
        Self {
            signature: Signature::exact(vec![labels_type()], Volatility::Immutable),
        }
    }
}

impl Default for LabelsFingerprint {
    fn default() -> Self {
        Self::new()
    }
}

pub fn labels_fingerprint() -> ScalarUDF {
    ScalarUDF::from(LabelsFingerprint::new())
}

impl ScalarUDFImpl for LabelsFingerprint {
    fn name(&self) -> &str {
        "labels_fingerprint"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(DataType::UInt64)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let labels = args.args[0].to_array(args.number_rows)?;
        let labels = labels.as_list::<i32>();
        let entries = labels.values().as_struct();
        let keys = entries.column(0).as_string_view();
        let values = entries.column(1).as_string_view();
        let offsets = labels.value_offsets();

        let mut fingerprints = UInt64Builder::with_capacity(labels.len());
        for row in 0..labels.len() {
            if labels.is_null(row) {
                fingerprints.append_null();
                continue;
            }

            let mut hasher = DefaultHasher::new();
            for i in offsets[row] as usize..offsets[row + 1] as usize {
                keys.value(i).hash(&mut hasher);
                values.value(i).hash(&mut hasher);
            }
            fingerprints.append_value(hasher.finish());
        }

        Ok(ColumnarValue::Array(
            Arc::new(fingerprints.finish()) as ArrayRef
        ))
    }
}

/// `labels_without(labels, name, …) -> List<Struct<key, value>>`.
///
/// A label set with those names removed — the series identity `without (…)`
/// groups by. Takes the canonical form from `label_set`, and stays canonical:
/// dropping entries keeps the rest sorted and unique.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct LabelsWithout {
    signature: Signature,
}

impl LabelsWithout {
    pub fn new() -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

impl Default for LabelsWithout {
    fn default() -> Self {
        Self::new()
    }
}

pub fn labels_without() -> ScalarUDF {
    ScalarUDF::from(LabelsWithout::new())
}

impl ScalarUDFImpl for LabelsWithout {
    fn name(&self) -> &str {
        "labels_without"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(labels_type())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let (labels, excluded) = args.args.split_first().ok_or_else(|| {
            DataFusionError::Internal("labels_without needs a labels column".into())
        })?;

        // The names are literals, as they come from the query text.
        let excluded = excluded
            .iter()
            .map(|name| match name {
                ColumnarValue::Scalar(ScalarValue::Utf8(Some(name))) => Ok(name.as_str()),
                _ => Err(DataFusionError::NotImplemented(
                    "labels_without: a label name must be a string literal".to_string(),
                )),
            })
            .collect::<Result<Vec<_>>>()?;

        let labels = labels.to_array(args.number_rows)?;
        let labels = labels.as_list::<i32>();
        let entries = labels.values().as_struct();
        let keys = entries.column(0).as_string_view();
        let values = entries.column(1).as_string_view();
        let offsets = labels.value_offsets();

        let mut kept =
            ListBuilder::new(StructBuilder::from_fields(label_fields(), args.number_rows));

        for row in 0..labels.len() {
            if labels.is_null(row) {
                kept.append_null();
                continue;
            }

            let entries = kept.values();
            for i in offsets[row] as usize..offsets[row + 1] as usize {
                let key = keys.value(i);
                if excluded.contains(&key) {
                    continue;
                }
                entries
                    .field_builder::<StringViewBuilder>(0)
                    .expect("field 0 is Utf8View")
                    .append_value(key);
                entries
                    .field_builder::<StringViewBuilder>(1)
                    .expect("field 1 is Utf8View")
                    .append_value(values.value(i));
                entries.append(true);
            }
            kept.append(true);
        }

        Ok(ColumnarValue::Array(Arc::new(kept.finish()) as ArrayRef))
    }
}
