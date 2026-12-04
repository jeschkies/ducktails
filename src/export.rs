//! Writes a catalog's lines out as Parquet, in the shape the Parquet catalog
//! reads back: `timestamp`, `line`, then a column per label.
//!
//! The point is to take a format built for appending (Loki's chunks: a block of
//! lines per stream, found through an index) and lay the same lines out for
//! scanning. Stream labels become columns, and so does structured metadata,
//! which a chunk stores per *entry*. A column per metadata key is what keeps the
//! two stores equivalent: the Parquet catalog treats every column that is not
//! `timestamp` or `line` as a label, so a query groups and filters on them the
//! way it does on a chunk's metadata.

use std::path::Path;

use chrono::{DateTime, Utc};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::TableParquetOptions;
use datafusion::dataframe::{DataFrame, DataFrameWriteOptions};
use datafusion::error::{DataFusionError, Result};
use datafusion::functions::core::expr_fn::get_field;
use datafusion::logical_expr::{Expr as DfExpr, LogicalPlanBuilder, cast, col, lit};
use datafusion::scalar::ScalarValue;

use crate::catalog::Catalog;
use crate::table::{LABELS, LINE, TIMESTAMP, is_label};
use crate::udf::label_value;

/// How to lay the file out.
#[derive(Debug, Clone)]
pub struct Layout {
    /// The window to export: `from` exclusive, `to` inclusive, like a query. A
    /// Loki catalog needs one, because the index will not answer "everything".
    pub from: DateTime<Utc>,
    pub to: DateTime<Utc>,
    /// Structured metadata keys to turn into columns; `None` finds every key the
    /// window has, which is the only way to be sure none is dropped.
    pub metadata: Option<Vec<String>>,
    /// Columns to sort by, first is most significant. The order is the layout:
    /// it decides which row groups a filter can skip.
    pub sort_by: Vec<String>,
    /// Rows per row group, which is also the unit statistics pruning skips.
    pub row_group_rows: usize,
}

/// The columns the file will have, as expressions over the catalog's scan.
///
/// Stream labels first, because a catalog hands them over as dictionaries and a
/// file wants plain strings (Parquet dictionary-encodes them on disk anyway, and
/// a plain string column is one whose statistics prune on equality). Then each
/// metadata key. One that shares a name with a stream label is written as
/// `<key>_extracted`, which is what Loki calls it when both are on an entry.
fn columns(stream_labels: &[String], metadata: &[String]) -> Vec<DfExpr> {
    let mut columns = vec![col(TIMESTAMP), cast(col(LINE), DataType::Utf8).alias(LINE)];

    columns.extend(
        stream_labels
            .iter()
            .map(|name| cast(col(name), DataType::Utf8).alias(name)),
    );

    columns.extend(metadata.iter().map(|key| {
        let name = if stream_labels.contains(key) {
            format!("{key}_extracted")
        } else {
            key.clone()
        };
        cast(
            label_value().call(vec![col(LABELS), lit(key.as_str())]),
            DataType::Utf8,
        )
        .alias(name)
    }));

    columns
}

/// Every structured metadata key an entry in the window carries.
///
/// Read rather than listed: a corpus has the keys its writers gave it, and one
/// that is missing from the file is a label a query then cannot filter on or
/// group by, with no error to say so.
async fn metadata_keys(
    ctx: &datafusion::execution::context::SessionContext,
    windowed: LogicalPlanBuilder,
) -> Result<Vec<String>> {
    let plan = windowed
        .project(vec![col(LABELS)])?
        .unnest_column(LABELS)?
        .project(vec![get_field(col(LABELS), "key").alias("key")])?
        .aggregate(vec![col("key")], Vec::<DfExpr>::new())?
        .sort(vec![col("key").sort(true, false)])?
        .build()?;

    let mut keys = Vec::new();
    for batch in ctx.execute_logical_plan(plan).await?.collect().await? {
        let column = datafusion::arrow::compute::cast(batch.column(0), &DataType::Utf8)?;
        let column = datafusion::arrow::array::cast::AsArray::as_string::<i32>(&column);
        keys.extend(column.iter().flatten().map(str::to_string));
    }
    Ok(keys)
}

/// Reads `catalog` over the layout's window and writes it to `file`. Returns the
/// number of rows written.
pub async fn parquet(
    ctx: &datafusion::execution::context::SessionContext,
    catalog: &Catalog,
    file: &Path,
    layout: &Layout,
) -> Result<u64> {
    let scan = catalog.scan()?;
    let stream_labels: Vec<String> = scan
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .filter(|name| is_label(name))
        .collect();

    let instant = |at: DateTime<Utc>| {
        lit(ScalarValue::TimestampNanosecond(
            at.timestamp_nanos_opt(),
            None,
        ))
    };

    let windowed = scan.filter(
        col(TIMESTAMP)
            .gt(instant(layout.from))
            .and(col(TIMESTAMP).lt_eq(instant(layout.to))),
    )?;

    let metadata = match &layout.metadata {
        Some(keys) => keys.clone(),
        None => {
            let keys = metadata_keys(ctx, windowed.clone()).await?;
            eprintln!(
                "structured metadata: {} keys: {}",
                keys.len(),
                keys.join(", ")
            );
            keys
        }
    };

    let plan = windowed
        .project(columns(&stream_labels, &metadata))?
        .build()?;

    let written: Vec<String> = plan
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    for name in &layout.sort_by {
        if !written.contains(name) {
            return Err(DataFusionError::Plan(format!(
                "cannot sort by {name:?}: the file has {}",
                written.join(", ")
            )));
        }
    }

    let sort: Vec<_> = layout
        .sort_by
        .iter()
        .map(|name| col(name).sort(true, true))
        .collect();

    let mut options = TableParquetOptions::default();
    options.global.max_row_group_size = layout.row_group_rows;

    let frame = DataFrame::new(ctx.state(), plan);
    let counted = frame
        .write_parquet(
            file.to_str()
                .ok_or_else(|| DataFusionError::Plan(format!("{} is not UTF-8", file.display())))?,
            DataFrameWriteOptions::new()
                .with_single_file_output(true)
                .with_sort_by(sort),
            Some(options),
        )
        .await?;

    // The sink answers with one row holding the count.
    let rows = counted
        .first()
        .and_then(|batch| {
            datafusion::arrow::array::cast::AsArray::as_primitive_opt::<
                datafusion::arrow::datatypes::UInt64Type,
            >(batch.column(0))
        })
        .map(|count| count.value(0))
        .unwrap_or(0);
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(columns: &[DfExpr]) -> Vec<String> {
        columns
            .iter()
            .map(|column| column.schema_name().to_string())
            .collect()
    }

    /// A metadata key that is also a stream label must not overwrite it: two
    /// columns of one name would make the file unreadable.
    #[test]
    fn a_metadata_key_that_collides_is_suffixed() {
        let streams = vec!["pod".to_string(), "env".to_string()];
        let metadata = vec!["pod".to_string(), "trace_id".to_string()];

        let written = names(&columns(&streams, &metadata));

        assert!(
            written.iter().any(|name| name == "pod_extracted"),
            "{written:?}"
        );
        assert!(written.iter().any(|name| name == "trace_id"), "{written:?}");
        assert_eq!(written.iter().filter(|name| *name == "pod").count(), 1);
    }
}
