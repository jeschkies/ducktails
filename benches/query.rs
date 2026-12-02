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
