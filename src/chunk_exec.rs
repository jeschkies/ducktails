//! Reading chunks while the query runs, not while it is planned.
//!
//! `TableProvider::scan` is asked for a *plan*. Handing back a memory source
//! means fetching and decoding every chunk a query touches before a single row
//! moves — serially, with all of it resident at once. This is the plan instead:
//! each partition holds a list of chunk references and decodes them one at a
//! time as the rows are pulled, so what is in memory is one chunk per partition
//! rather than every chunk in the window.

use std::fmt;
use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, DictionaryArray, Int32Array, RecordBatch, RecordBatchOptions, StringArray,
};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::datatypes::{Int32Type, SchemaRef};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::StreamExt as _;

use crate::chunk::{Chunk, decode};
use crate::chunk_store::ChunkStore;
use crate::proto::indexgatewaypb::ChunkRef;

/// One partition's worth of chunks.
type Partition = Vec<ChunkRef>;

#[derive(Debug)]
pub struct ChunkScan {
    store: ChunkStore,
    /// The chunks to read, split into partitions. A chunk is the unit the index
    /// hands out and the unit the store fetches, so it is also the unit of
    /// parallelism — grouped, because a window can touch thousands and a
    /// partition each would be thousands of tasks.
    partitions: Vec<Partition>,
    /// The label columns, in schema order, so a chunk's own labels land in the
    /// right ones.
    labels: Arc<Vec<String>>,
    /// What this plan emits: the projection applied, if there was one.
    projected_schema: SchemaRef,
    projection: Option<Arc<Vec<usize>>>,
    properties: Arc<PlanProperties>,
}

impl ChunkScan {
    pub fn new(
        store: ChunkStore,
        refs: Vec<ChunkRef>,
        labels: Arc<Vec<String>>,
        table_schema: SchemaRef,
        projection: Option<&Vec<usize>>,
        target_partitions: usize,
    ) -> Result<Self> {
        let projected_schema = match projection {
            Some(projection) => Arc::new(table_schema.project(projection)?),
            None => Arc::clone(&table_schema),
        };

        // Round-robin rather than consecutive runs, so a window whose chunks
        // vary in size spreads the big ones out.
        let groups = target_partitions.max(1).min(refs.len().max(1));
        let mut partitions: Vec<Partition> = vec![Vec::new(); groups];
        for (i, chunk) in refs.into_iter().enumerate() {
            partitions[i % groups].push(chunk);
        }

        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&projected_schema)),
            Partitioning::UnknownPartitioning(partitions.len()),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));

        Ok(Self {
            store,
            partitions,
            labels,
            projected_schema,
            projection: projection.map(|projection| Arc::new(projection.clone())),
            properties,
        })
    }

    /// A chunk's entries in the projected shape: the columns the chunk has, and
    /// a column per *requested* stream label.
    ///
    /// A stream label is one value for the whole chunk, so it is a dictionary of
    /// one entry with every key zero — a fill, not a row-by-row build — and a
    /// label nobody asked for is never built at all.
    fn batch(
        chunk: Chunk,
        labels: &[String],
        schema: &SchemaRef,
        projection: Option<&Vec<usize>>,
    ) -> Result<RecordBatch> {
        let rows = chunk.entries.num_rows();
        // Label columns follow the chunk's own, in the table's schema order.
        let own = chunk.entries.num_columns();
        let wanted: Vec<usize> = match projection {
            Some(projection) => projection.clone(),
            None => (0..own + labels.len()).collect(),
        };

        let columns = wanted
            .into_iter()
            .map(|index| match index.checked_sub(own) {
                None => Ok(Arc::clone(chunk.entries.column(index))),
                Some(label) => {
                    let name = labels.get(label).ok_or_else(|| {
                        DataFusionError::Internal(format!("no label column {index}"))
                    })?;
                    let value = chunk
                        .labels
                        .iter()
                        .find(|(candidate, _)| candidate == name)
                        .map(|(_, value)| value.as_str());
                    Ok(constant(value, rows))
                }
            })
            .collect::<Result<Vec<ArrayRef>>>()?;

        // The row count is explicit because a projection of no columns — a
        // `count(*)` — still has rows.
        RecordBatch::try_new_with_options(
            Arc::clone(schema),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )
        .map_err(|e| DataFusionError::Execution(format!("building a batch from a chunk: {e}")))
    }
}

/// `value` down `rows` rows, as a dictionary of one entry. Absent is a column of
/// nulls, which needs a values array of something, so it gets one empty string.
fn constant(value: Option<&str>, rows: usize) -> ArrayRef {
    let (keys, values) = match value {
        Some(value) => (
            Int32Array::from_value(0, rows),
            StringArray::from(vec![value]),
        ),
        None => (
            Int32Array::new(vec![0; rows].into(), Some(NullBuffer::new_null(rows))),
            StringArray::from(vec![""]),
        ),
    };
    Arc::new(DictionaryArray::<Int32Type>::new(keys, Arc::new(values)))
}

impl DisplayAs for ChunkScan {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        let chunks: usize = self.partitions.iter().map(Vec::len).sum();
        write!(
            f,
            "ChunkScan: chunks={chunks}, partitions={}",
            self.partitions.len()
        )
    }
}

impl ExecutionPlan for ChunkScan {
    fn name(&self) -> &str {
        "ChunkScan"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    /// No expressions of its own: the chunks to read were chosen while planning,
    /// and everything else happens above this.
    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_expr::PhysicalExpr>,
        ) -> Result<datafusion::common::tree_node::TreeNodeRecursion>,
    ) -> Result<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    /// One chunk at a time, in order, as the rows are pulled.
    ///
    /// `unfold` rather than a loop that collects: the future for chunk *n + 1*
    /// is not created until chunk *n*'s batch has been taken, which is what
    /// keeps a partition's memory to one chunk.
    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let chunks = self
            .partitions
            .get(partition)
            .cloned()
            .ok_or_else(|| DataFusionError::Internal(format!("no partition {partition}")))?;

        let store = self.store.clone();
        let labels = Arc::clone(&self.labels);
        let projected_schema = Arc::clone(&self.projected_schema);
        let projection = self.projection.clone();

        let stream = futures::stream::unfold(chunks.into_iter(), move |mut chunks| {
            let store = store.clone();
            let labels = Arc::clone(&labels);
            let projected_schema = Arc::clone(&projected_schema);
            let projection = projection.clone();

            async move {
                let chunk = chunks.next()?;
                let batch = async {
                    let object = store.get(&chunk).await?;
                    let decoded = decode(&object)?;
                    Self::batch(decoded, &labels, &projected_schema, projection.as_deref())
                }
                .await;
                Some((batch, chunks))
            }
        });

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.projected_schema),
            stream.boxed(),
        )))
    }
}
