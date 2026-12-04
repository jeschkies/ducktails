//! The UDFs that read and rewrite a `labels` list.
//!
//! A parser stage writes `List<Struct<key, value>>`; these read one value out of
//! it, hash a row's whole label set into a series key, and drop the names a
//! `without (…)` grouping excludes.

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, FixedSizeBinaryArray, ListBuilder, StringViewArray,
    StringViewBuilder, StructBuilder, UInt32Builder,
};
use datafusion::arrow::buffer::Buffer;
use datafusion::arrow::compute::take;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use datafusion::common::hash_utils::{RandomState, create_hashes};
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

/// `series_hash(labels, name, column, …) -> FixedSizeBinary(16)`.
///
/// A series' identity as a 128-bit hash: the stream labels, which arrive as
/// columns given as `name, column` pairs, and the entries of the `labels` list.
/// It is a *grouping key*, so what matters is that two rows carrying the same
/// labels hash alike, and nothing about it needs to be read back.
///
/// The rules are the ones a label set has, applied without building one:
///
/// - **Order does not matter.** The list's entries are combined by addition, so
///   `a=1 b=2` and `b=2 a=1` are one series, and no sort is needed.
/// - **A stream label outranks a list entry of the same name**, as it does in
///   Loki; the entry is left out.
/// - **The last duplicate wins**: a parser may emit one key twice and the newest
///   is the live one. Entries with a NULL value are absent.
/// - **`exclude` names are dropped from the list**, which is what `without (…)`
///   asks. The planner leaves excluded *columns* out of the arguments.
///
/// 128 bits because a collision merges two series silently, where the
/// fingerprint this replaces only ever miscounted them.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SeriesHash {
    exclude: Vec<String>,
    signature: Signature,
}

impl SeriesHash {
    pub fn new(exclude: Vec<String>) -> Self {
        Self {
            exclude,
            // Variadic, because the number of label columns is the catalog's
            // business.
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

pub fn series_hash(exclude: Vec<String>) -> ScalarUDF {
    ScalarUDF::from(SeriesHash::new(exclude))
}

/// Two hash states, so a series gets 128 bits from two independent 64-bit ones.
const LOW: RandomState = RandomState::with_seed(0x5eed_0001);
const HIGH: RandomState = RandomState::with_seed(0x5eed_0002);

impl ScalarUDFImpl for SeriesHash {
    fn name(&self) -> &str {
        "series_hash"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(DataType::FixedSizeBinary(16))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let rows = args.number_rows;
        let (labels, columns) = args.args.split_first().ok_or_else(|| {
            DataFusionError::Internal("series_hash needs at least a labels column".into())
        })?;
        if columns.len() % 2 != 0 {
            return Err(DataFusionError::Internal(
                "series_hash takes a name and a column per label".into(),
            ));
        }

        // The stream labels: names are literals, columns are arrays. Hashed a
        // column at a time, which for a dictionary hashes each distinct value
        // once and looks the rest up.
        let mut names: Vec<&str> = Vec::with_capacity(columns.len() / 2);
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(columns.len() / 2);
        for pair in columns.as_chunks::<2>().0 {
            match &pair[0] {
                ColumnarValue::Scalar(ScalarValue::Utf8(Some(name))) => {
                    names.push(name.as_str());
                    arrays.push(pair[1].to_array(rows)?);
                }
                _ => {
                    return Err(DataFusionError::NotImplemented(
                        "series_hash: a label name must be a string literal".to_string(),
                    ));
                }
            }
        }

        let mut low = vec![0_u64; rows];
        let mut high = vec![0_u64; rows];
        if !arrays.is_empty() {
            create_hashes(&arrays, &LOW, &mut low)?;
            create_hashes(&arrays, &HIGH, &mut high)?;
        }

        let extracted = labels.to_array(rows)?;
        let extracted = extracted.as_list::<i32>();
        let entries = extracted.values().as_struct();
        let keys = entries.column(0).as_string_view();
        let values = entries.column(1).as_string_view();
        let offsets = extracted.value_offsets();

        // Per entry, not per row: one pass hashes every pair in the batch, and
        // the rows then only add. `key_hash` is what a collision with a stream
        // label or an earlier duplicate is looked for by.
        let entry_count = keys.len();
        let mut key_hash = vec![0_u64; entry_count];
        let mut pair_low = vec![0_u64; entry_count];
        let mut pair_high = vec![0_u64; entry_count];
        if entry_count > 0 {
            let key_array: ArrayRef = Arc::new(keys.clone());
            let value_array: ArrayRef = Arc::new(values.clone());
            create_hashes([&key_array], &LOW, &mut key_hash)?;
            create_hashes([&key_array, &value_array], &LOW, &mut pair_low)?;
            create_hashes([&key_array, &value_array], &HIGH, &mut pair_high)?;
        }

        // The stream labels' names as the key hashes see them, so a collision is
        // a comparison of integers first and of strings only when they match.
        let name_array: ArrayRef = Arc::new(StringViewArray::from_iter_values(names.iter()));
        let mut name_hash = vec![0_u64; names.len()];
        if !names.is_empty() {
            create_hashes([&name_array], &LOW, &mut name_hash)?;
        }

        let mut seen: Vec<(u64, usize)> = Vec::new();
        for row in 0..rows {
            if extracted.is_null(row) {
                continue;
            }

            seen.clear();
            let (start, end) = (offsets[row] as usize, offsets[row + 1] as usize);
            // Newest first, so a duplicate is the *older* of the two.
            for i in (start..end).rev() {
                if values.is_null(i) {
                    continue;
                }
                let (hash, key) = (key_hash[i], keys.value(i));

                if self.exclude.iter().any(|name| name == key) {
                    continue;
                }
                let shadowed = name_hash.iter().enumerate().any(|(column, &named)| {
                    named == hash && names[column] == key && !arrays[column].is_null(row)
                });
                if shadowed {
                    continue;
                }
                if seen
                    .iter()
                    .any(|&(other, j)| other == hash && keys.value(j) == key)
                {
                    continue;
                }

                seen.push((hash, i));
                low[row] = low[row].wrapping_add(pair_low[i]);
                high[row] = high[row].wrapping_add(pair_high[i]);
            }
        }

        let mut bytes = Vec::with_capacity(rows * 16);
        for row in 0..rows {
            bytes.extend_from_slice(&low[row].to_le_bytes());
            bytes.extend_from_slice(&high[row].to_le_bytes());
        }
        let hashes = FixedSizeBinaryArray::try_new(16, Buffer::from_vec(bytes), None)?;
        Ok(ColumnarValue::Array(Arc::new(hashes) as ArrayRef))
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
