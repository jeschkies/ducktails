//! `keep_first(x)`: some row's `x` for each group — the first one seen.
//!
//! A series is grouped by a hash, so every row of a group has the same labels
//! and any of them will do. `first_value` is the obvious aggregate and the wrong
//! one for a wide struct: for a nested type DataFusion extracts a one-row
//! `ScalarValue` for *every group in every batch* and then measures it, which is
//! millions of small allocations when a query has thousands of series.
//!
//! This copies a row only the first time its group appears, and does so for all
//! of a batch's new groups in one `take`. A group seen again costs a lookup.

use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, UInt32Array, new_null_array};
use datafusion::arrow::compute::{interleave, take};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::function::AccumulatorArgs;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, EmitTo, GroupsAccumulator, Signature, Volatility,
};

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct KeepFirst {
    signature: Signature,
}

impl KeepFirst {
    fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

pub fn keep_first() -> AggregateUDF {
    AggregateUDF::new_from_impl(KeepFirst::new())
}

impl AggregateUDFImpl for KeepFirst {
    fn name(&self) -> &str {
        "keep_first"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(arg_types[0].clone())
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(First {
            kept: ScalarValue::try_from(args.return_field.data_type())?,
        }))
    }

    fn groups_accumulator_supported(&self, _args: AccumulatorArgs) -> bool {
        true
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        Ok(Box::new(Groups {
            data_type: args.return_field.data_type().clone(),
            pieces: Vec::new(),
            slots: Vec::new(),
            bytes: 0,
        }))
    }
}

/// One group's value, for the paths that do not have groups.
#[derive(Debug)]
struct First {
    kept: ScalarValue,
}

impl Accumulator for First {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        if self.kept.is_null()
            && let Some(row) = (0..values[0].len()).find(|&row| values[0].is_valid(row))
        {
            self.kept = ScalarValue::try_from_array(&values[0], row)?;
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(self.kept.clone())
    }

    fn size(&self) -> usize {
        size_of::<Self>() + self.kept.size()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.kept.clone()])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.update_batch(states)
    }
}

/// Where a group's row is: which piece, and the row within it.
type Slot = Option<(u32, u32)>;

/// The kept rows of every group, as the few arrays they were `take`n into.
struct Groups {
    data_type: DataType,
    /// One array per batch that brought a new group, holding just those rows.
    pieces: Vec<ArrayRef>,
    slots: Vec<Slot>,
    /// What `pieces` hold, counted when they are added: asking an array its size
    /// is not free, and DataFusion asks after every batch.
    bytes: usize,
}

impl Groups {
    fn keep_new(
        &mut self,
        values: &ArrayRef,
        group_indices: &[usize],
        filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        self.slots.resize(total_num_groups, None);

        let mut rows: Vec<u32> = Vec::new();
        for (row, &group) in group_indices.iter().enumerate() {
            if self.slots[group].is_some()
                || values.is_null(row)
                || filter.is_some_and(|filter| !filter.value(row))
            {
                continue;
            }
            self.slots[group] = Some((self.pieces.len() as u32, rows.len() as u32));
            rows.push(row as u32);
        }

        if !rows.is_empty() {
            let piece = take(values.as_ref(), &UInt32Array::from(rows), None)?;
            self.bytes += piece.get_array_memory_size();
            self.pieces.push(piece);
        }
        Ok(())
    }

    /// The first `n` groups' rows, in group order; a group with none is NULL.
    fn emit(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        let count = match emit_to {
            EmitTo::All => self.slots.len(),
            EmitTo::First(n) => n,
        };

        // One extra piece, a single NULL, for the groups that kept nothing.
        let empty = new_null_array(&self.data_type, 1);
        let mut sources: Vec<&dyn Array> = self.pieces.iter().map(|piece| piece.as_ref()).collect();
        let null_piece = sources.len();
        sources.push(empty.as_ref());

        let picks: Vec<(usize, usize)> = self.slots[..count]
            .iter()
            .map(|slot| match slot {
                Some((piece, row)) => (*piece as usize, *row as usize),
                None => (null_piece, 0),
            })
            .collect();

        let emitted = match picks.is_empty() {
            true => new_null_array(&self.data_type, 0),
            false => interleave(&sources, &picks)?,
        };
        self.slots.drain(..count);
        if self.slots.is_empty() {
            self.pieces.clear();
            self.bytes = 0;
        }
        Ok(emitted)
    }
}

impl GroupsAccumulator for Groups {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        let [values] = values else {
            return Err(DataFusionError::Internal(
                "keep_first takes one argument".into(),
            ));
        };
        self.keep_new(values, group_indices, opt_filter, total_num_groups)
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        self.emit(emit_to)
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        Ok(vec![self.emit(emit_to)?])
    }

    /// A partial state is the same array: a group that kept nothing is NULL, and
    /// a NULL never overwrites, so merging is the same as updating.
    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> Result<()> {
        self.update_batch(values, group_indices, None, total_num_groups)
    }

    /// Not offered (`supports_convert_to_state` stays false), so never called.
    fn convert_to_state(
        &self,
        _values: &[ArrayRef],
        _opt_filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        Err(DataFusionError::NotImplemented(
            "keep_first does not convert rows to state".into(),
        ))
    }

    fn size(&self) -> usize {
        size_of::<Self>() + self.bytes + self.slots.capacity() * size_of::<Slot>()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::StringArray;

    use super::*;

    fn groups() -> Groups {
        Groups {
            data_type: DataType::Utf8,
            pieces: Vec::new(),
            slots: Vec::new(),
            bytes: 0,
        }
    }

    fn strings(array: &ArrayRef) -> Vec<Option<String>> {
        let array = array
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("strings");
        array
            .iter()
            .map(|value| value.map(str::to_string))
            .collect()
    }

    #[test]
    fn the_first_row_of_each_group_is_kept_across_batches() {
        let mut groups = groups();
        let batch: ArrayRef = Arc::new(StringArray::from(vec!["a0", "b0", "a1"]));
        groups.update_batch(&[batch], &[0, 1, 0], None, 2).unwrap();
        // A later batch: group 0 again, which must not overwrite, and a new one.
        let batch: ArrayRef = Arc::new(StringArray::from(vec!["a2", "c0"]));
        groups.update_batch(&[batch], &[0, 2], None, 3).unwrap();

        let out = groups.evaluate(EmitTo::All).unwrap();
        assert_eq!(
            strings(&out),
            vec![Some("a0".into()), Some("b0".into()), Some("c0".into())]
        );
    }

    #[test]
    fn a_group_that_kept_nothing_is_null_and_does_not_overwrite_when_merged() {
        let mut groups = groups();
        let batch: ArrayRef = Arc::new(StringArray::from(vec!["x"]));
        groups.update_batch(&[batch], &[2], None, 3).unwrap();
        let state = groups.state(EmitTo::All).unwrap();
        assert_eq!(strings(&state[0]), vec![None, None, Some("x".into())]);

        // Merging that state into a fresh accumulator keeps only what was kept.
        let mut merged = self::groups();
        merged.merge_batch(&state, &[0, 1, 2], 3).unwrap();
        let later: ArrayRef = Arc::new(StringArray::from(vec!["y"]));
        merged.update_batch(&[later], &[0], None, 3).unwrap();
        assert_eq!(
            strings(&merged.evaluate(EmitTo::All).unwrap()),
            vec![Some("y".into()), None, Some("x".into())]
        );
    }

    #[test]
    fn emitting_the_first_groups_shifts_the_rest_down() {
        let mut groups = groups();
        let batch: ArrayRef = Arc::new(StringArray::from(vec!["a", "b", "c"]));
        groups.update_batch(&[batch], &[0, 1, 2], None, 3).unwrap();

        let head = groups.evaluate(EmitTo::First(2)).unwrap();
        assert_eq!(strings(&head), vec![Some("a".into()), Some("b".into())]);
        let rest = groups.evaluate(EmitTo::All).unwrap();
        assert_eq!(strings(&rest), vec![Some("c".into())]);
    }
}
