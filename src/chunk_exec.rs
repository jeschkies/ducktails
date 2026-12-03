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

use datafusion::arrow::array::{ArrayRef, RecordBatch, StringViewBuilder};
use datafusion::arrow::datatypes::SchemaRef;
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
    /// The table's full schema, which a chunk's batch is built in.
    table_schema: SchemaRef,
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
            table_schema,
            projected_schema,
            projection: projection.map(|projection| Arc::new(projection.clone())),
            properties,
        })
    }

    /// A chunk's entries in the table's shape: its two columns, an empty
    /// `labels` list, and this chunk's label values down each label column.
    fn batch(
        chunk: Chunk,
        labels: &[String],
        schema: &SchemaRef,
        projection: Option<&Vec<usize>>,
    ) -> Result<RecordBatch> {
        let rows = chunk.entries.num_rows();
        let mut columns: Vec<ArrayRef> = vec![
            Arc::clone(chunk.entries.column(0)),
            Arc::clone(chunk.entries.column(1)),
            // The structured metadata the chunk carried, which is where a label
            // filter and a grouping key find it — and which a parser stage
            // appends to rather than replaces.
            Arc::clone(chunk.entries.column(2)),
        ];

        for label in labels {
            let value = chunk
                .labels
                .iter()
                .find(|(name, _)| name == label)
                .map(|(_, value)| value.as_str());

            // One value for the whole chunk: every line in it is one stream's.
            let mut builder = StringViewBuilder::with_capacity(rows);
            match value {
                Some(value) => (0..rows).for_each(|_| builder.append_value(value)),
                None => (0..rows).for_each(|_| builder.append_null()),
            }
            columns.push(Arc::new(builder.finish()) as ArrayRef);
        }

        let batch = RecordBatch::try_new(Arc::clone(schema), columns).map_err(|e| {
            DataFusionError::Execution(format!("building a batch from a chunk: {e}"))
        })?;

        match projection {
            Some(projection) => Ok(batch.project(projection)?),
            None => Ok(batch),
        }
    }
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
        let table_schema = Arc::clone(&self.table_schema);
        let projection = self.projection.clone();

        let stream = futures::stream::unfold(chunks.into_iter(), move |mut chunks| {
            let store = store.clone();
            let labels = Arc::clone(&labels);
            let table_schema = Arc::clone(&table_schema);
            let projection = projection.clone();

            async move {
                let chunk = chunks.next()?;
                let batch = async {
                    let object = store.get(&chunk).await?;
                    let decoded = decode(&object)?;
                    Self::batch(decoded, &labels, &table_schema, projection.as_deref())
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
