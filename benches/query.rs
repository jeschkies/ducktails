//! Times the query pipeline and counts what it allocates.
//!
//! Single threaded, one partition, on purpose: `AllocProfiler` attributes
//! allocations made on the benchmark's own thread, so a multi-threaded runtime
//! would quietly drop everything DataFusion does on its workers — the numbers
//! would look better than they are.
//!
//! The `line` and `labels` columns are `Utf8View` over the file's own bytes, so
//! "AllocatedBytes" is the claim under test: parsing a logfmt line should cost
//! views, not copies.

use std::fmt::Write as _;

use chrono::{DateTime, TimeDelta, Utc};

use datafusion::error::Result;
use datafusion::execution::context::SessionContext;
use datafusion::prelude::SessionConfig;
use ducktails::catalog::Catalog;
use ducktails::parser::Parser;
use ducktails::plan::plan;
use ducktails::query::Query;
use ducktails::table::read_source;
use tempfile::{TempDir, tempdir};

/// Enough lines to dwarf the fixed cost of planning, small enough to iterate on.
const LINES: usize = 20_000;

#[global_allocator]
static ALLOC: divan::AllocProfiler = divan::AllocProfiler::system();

fn main() {
    divan::main();
}

/// The instant the queries are evaluated at. Fixed, so a window covers the same
/// rows on every run.
const NOW: &str = "2026-11-27T10:00:00Z";

/// A logfmt file of `LINES` timestamped lines, a second apart, ending at `NOW`.
/// A tenth are errors, so the filters below have something to reject.
///
/// Values straddle the 12-byte inline limit deliberately: `level` and `status`
/// fit inside a view, `msg` and `caller` do not, so both paths are exercised.
/// The timestamps are real, so the window and the metric queries mean something.
fn logfmt_file() -> (TempDir, String) {
    let dir = tempdir().expect("tempdir");
    let path = dir.path().join("app.log");
    let end: DateTime<Utc> = NOW.parse().expect("instant");

    let mut contents = String::with_capacity(LINES * 160);
    for i in 0..LINES {
        let level = if i % 10 == 0 { "error" } else { "info" };
        let at = end - TimeDelta::seconds((LINES - i) as i64);
        writeln!(
            contents,
            r#"{} level={level} caller=handler.go:{i} msg="request {i} completed in a reasonable time" status=200 duration=12ms"#,
            at.format("%Y-%m-%dT%H:%M:%SZ")
        )
        .expect("writing to a String cannot fail");
    }
    std::fs::write(&path, contents).expect("write app.log");

    (dir, path.to_string_lossy().into_owned())
}

/// Parse, plan, execute, collect — everything the CLI does bar printing.
async fn run(pattern: &str, query: &str) -> Result<usize> {
    let ast = Parser::parse(query).expect("benchmark query must parse");
    let now: DateTime<Utc> = NOW.parse().expect("instant");
    // No limit: a limit would measure how fast the first hundred rows arrive,
    // which is not the question.
    let query = Query::new(ast).with_end(Some(now));

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let batches = ctx
        .execute_logical_plan(plan(&Catalog::files(pattern), &query)?)
        .await?
        .collect()
        .await?;
    Ok(batches.iter().map(|b| b.num_rows()).sum())
}

/// As `run`, but evaluated at every `step` across the whole fixture.
async fn run_stepped(pattern: &str, query: &str, step: TimeDelta) -> Result<usize> {
    let ast = Parser::parse(query).expect("benchmark query must parse");
    let end: DateTime<Utc> = NOW.parse().expect("instant");
    let query = Query::new(ast)
        .with_start(Some(end - TimeDelta::seconds(LINES as i64)))
        .with_end(Some(end))
        .with_step(Some(step.to_std().expect("positive")));

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let batches = ctx
        .execute_logical_plan(plan(&Catalog::files(pattern), &query)?)
        .await?
        .collect()
        .await?;
    Ok(batches.iter().map(|b| b.num_rows()).sum())
}

/// File to `RecordBatch`, with no query on top: this is where `Utf8View` is
/// supposed to save a copy of the whole file.
#[divan::bench]
fn ingest(bencher: divan::Bencher) {
    let (_dir, path) = logfmt_file();

    bencher.bench_local(|| divan::black_box(read_source(&path).expect("reads")));
}

/// The pipeline, one stage at a time. Each query adds exactly one stage to the
/// one above it, so the deltas say what a stage costs.
/// The same metric queries, evaluated at every step across the window rather
/// than once.
///
/// A one-minute step against a five-minute range, so every line falls inside
/// five overlapping windows — the shape a Grafana panel asks for, and the one
/// that makes the fan-out visible.
#[divan::bench(args = [
    "count_over_time({}[5m])",
    "sum by (level) (count_over_time({} | logfmt [5m]))",
])]
fn range_query(bencher: divan::Bencher, query: &str) {
    let (_dir, pattern) = logfmt_file();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");

    bencher.bench_local(|| {
        divan::black_box(
            runtime
                .block_on(run_stepped(&pattern, query, TimeDelta::minutes(1)))
                .expect("runs"),
        )
    });
}

#[divan::bench(args = [
    "{}",
    r#"{} |= "error""#,
    "{} | logfmt",
    r#"{} | logfmt | level="error""#,
    r#"{} | logfmt | status>=500"#,
    r#"{} | logfmt | duration>10ms"#,
    // Metric queries. The range covers every line, so the aggregate sees all of
    // them rather than a corner of the file.
    "count_over_time({}[6h])",
    "sum(count_over_time({}[6h]))",
    // The two-level shape, and the one that pays for `label_set`: a series per
    // distinct label set, then combined by one label.
    "sum by (level) (count_over_time({} | logfmt [6h]))",
    "avg by (level) (count_over_time({} | logfmt [6h]))",
    // Two labels, in the two places a label can be wanted: one grouped on, one
    // filtered. Each costs its own pass over the line.
    "sum by (status) (count_over_time({} | logfmt | duration>10ms [6h]))",
])]
fn query(bencher: divan::Bencher, query: &str) {
    let (_dir, pattern) = logfmt_file();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");

    bencher.bench_local(|| divan::black_box(runtime.block_on(run(&pattern, query)).expect("runs")));
}

/// The Loki path: real chunks through `ChunkScan`, with stream labels as columns
/// and structured metadata in `labels` — the shape the benchmark corpus has, and
/// the one `provides_labels()` is true for.
///
/// One chunk from the corpus, copied under many keys. The bytes are identical,
/// so every copy is the same stream and the same per-entry metadata; what varies
/// is the work of decoding and building batches, which is what is under test.
mod loki {
    use std::sync::Arc;

    use async_trait::async_trait;
    use base64::Engine as _;
    use datafusion::arrow::array::AsArray;
    use datafusion::arrow::datatypes::{SchemaRef, TimestampNanosecondType};
    use datafusion::catalog::{Session, TableProvider};
    use datafusion::datasource::TableType;
    use datafusion::logical_expr::Expr;
    use datafusion::physical_plan::ExecutionPlan;
    use ducktails::chunk::decode;
    use ducktails::chunk_exec::ChunkScan;
    use ducktails::chunk_store::ChunkStore;
    use ducktails::loki_table::loki_schema;
    use ducktails::proto::indexgatewaypb::ChunkRef;

    use super::*;

    /// 2377 entries over 2024-01-01, from the benchmark's own generator.
    const CHUNK: &[u8] = include_bytes!("../tests/fixtures/loki-chunk-metadata.bin");

    /// Copies of the chunk: about 238 thousand lines in all.
    const COPIES: usize = 100;

    #[derive(Debug)]
    struct Chunks {
        store: ChunkStore,
        refs: Vec<ChunkRef>,
        labels: Arc<Vec<String>>,
        schema: SchemaRef,
    }

    #[async_trait]
    impl TableProvider for Chunks {
        fn schema(&self) -> SchemaRef {
            Arc::clone(&self.schema)
        }
        fn table_type(&self) -> TableType {
            TableType::Base
        }
        async fn scan(
            &self,
            _state: &dyn Session,
            projection: Option<&Vec<usize>>,
            _filters: &[Expr],
            _limit: Option<usize>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(ChunkScan::new(
                self.store.clone(),
                self.refs.clone(),
                Arc::clone(&self.labels),
                self.schema(),
                projection,
                1,
            )?))
        }
    }

    pub struct Fixture {
        _dir: TempDir,
        catalog: Catalog,
        /// First and last entry, in nanoseconds.
        pub window: (i64, i64),
    }

    pub fn fixture() -> Fixture {
        let dir = tempdir().expect("tempdir");
        let decoded = decode(CHUNK).expect("decodes");
        let times = decoded
            .entries
            .column(0)
            .as_primitive::<TimestampNanosecondType>();
        let window = (
            *times.values().iter().min().expect("rows"),
            *times.values().iter().max().expect("rows"),
        );
        let labels: Vec<String> = decoded
            .labels
            .iter()
            .map(|(name, _)| name.clone())
            .collect();

        let mut refs = Vec::new();
        for i in 0..COPIES {
            let chunk = ChunkRef {
                fingerprint: i as u64 + 1,
                user_id: "fake".to_string(),
                from: 1,
                through: 2,
                checksum: 3,
            };
            // Where `ChunkStore::key` looks: the leaf is base64 on a filesystem.
            let leaf = base64::engine::general_purpose::STANDARD.encode("1:2:3");
            let path = dir
                .path()
                .join(format!("fake/{:x}/{leaf}", chunk.fingerprint));
            std::fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
            std::fs::write(path, CHUNK).expect("write chunk");
            refs.push(chunk);
        }

        let store = ChunkStore::open(&format!("file://{}", dir.path().display())).expect("store");
        let table = Chunks {
            store,
            refs,
            schema: loki_schema(&labels),
            labels: Arc::new(labels),
        };

        Fixture {
            catalog: Catalog::from_provider("chunks", Arc::new(table), true),
            _dir: dir,
            window,
        }
    }

    /// `step` of `None` is an instant query at the window's end.
    pub async fn run(fixture: &Fixture, query: &str, step: Option<TimeDelta>) -> Result<usize> {
        let ast = Parser::parse(query).expect("benchmark query must parse");
        let (from, to) = fixture.window;
        let end = DateTime::from_timestamp_nanos(to);
        let mut query = Query::new(ast).with_end(Some(end));
        if let Some(step) = step {
            query = query
                .with_start(Some(DateTime::from_timestamp_nanos(from)))
                .with_step(Some(step.to_std().expect("positive")));
        }

        let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
        let batches = ctx
            .execute_logical_plan(plan(&fixture.catalog, &query)?)
            .await?
            .collect()
            .await?;
        Ok(batches.iter().map(|b| b.num_rows()).sum())
    }
}

/// Log queries over chunks: the decode and the batch build, and what a filter
/// adds on top.
#[divan::bench(args = [
    "{}",
    r#"{} |= "error""#,
    r#"{env="staging"}"#,
])]
fn chunks_logs(bencher: divan::Bencher, query: &str) {
    let fixture = loki::fixture();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");

    bencher.bench_local(|| {
        divan::black_box(
            runtime
                .block_on(loki::run(&fixture, query, None))
                .expect("runs"),
        )
    });
}

/// Metric queries over chunks. The ungrouped ones key on every label a row
/// carries, structured metadata included, which is where `label_set` is paid.
#[divan::bench(args = [
    "count_over_time({}[24h])",
    "sum by (env) (count_over_time({}[24h]))",
    "sum without (pod) (count_over_time({}[24h]))",
    "avg by (env) (count_over_time({}[24h]))",
    "count by (env) (count_over_time({}[24h]))",
    "max by (env) (count_over_time({}[24h]))",
])]
fn chunks_metrics(bencher: divan::Bencher, query: &str) {
    let fixture = loki::fixture();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");

    bencher.bench_local(|| {
        divan::black_box(
            runtime
                .block_on(loki::run(&fixture, query, None))
                .expect("runs"),
        )
    });
}

/// The stepped shape the benchmark's `count_over_time` uses: every line falls in
/// several windows, so the series key is carried through the fan-out.
#[divan::bench(args = [
    "count_over_time({}[1h])",
    "sum by (env) (count_over_time({}[1h]))",
])]
fn chunks_range(bencher: divan::Bencher, query: &str) {
    let fixture = loki::fixture();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");

    bencher.bench_local(|| {
        divan::black_box(
            runtime
                .block_on(loki::run(&fixture, query, Some(TimeDelta::minutes(20))))
                .expect("runs"),
        )
    });
}
