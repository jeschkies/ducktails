//! Runs one query under dhat, to see *where* the allocations happen.
//!
//! The benchmark counts allocations; this names them.
//!
//!   cargo run --profile profiling --example profile -- '{} | logfmt | duration>10ms'
//!   cargo run --profile profiling --example profile -- 'count_over_time({}[5m])' 1m
//!
//! Or `scripts/alloc-flamegraph.sh`, which renders the result.
//!
//! Writes `dhat-heap.json`, which DHAT's viewer reads
//! (<https://nnethercote.github.io/dh_view/dh_view.html>) and
//! `dhat-to-flamegraph` turns into an SVG.
//!
//! Every allocation is intercepted and backtraced, so this runs an order of
//! magnitude slower than the benchmark. That is fine for one query and useless
//! inside a measurement loop, which is why it lives here and not in `benches`.

use std::fmt::Write as _;

use chrono::{DateTime, TimeDelta, Utc};
use datafusion::error::Result;
use datafusion::prelude::{SessionConfig, SessionContext};
use ducktails::catalog::Catalog;
use ducktails::parser::Parser;
use ducktails::plan::plan;
use ducktails::query::Query;
use ducktails::units::parse_duration;
use tempfile::{TempDir, tempdir};

#[global_allocator]
static ALLOC: dhat::Alloc = dhat::Alloc;

/// Matches the benchmark's fixture, so the two are talking about the same work.
const LINES: usize = 20_000;
const NOW: &str = "2026-11-27T10:00:00Z";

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

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let text = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "{} | logfmt".to_string());
    // A second argument makes it a range query, evaluated at every step.
    let step = std::env::args()
        .nth(2)
        .map(|step| parse_duration(&step).expect("a duration"));

    // The fixture is written before profiling starts, so it does not show up in
    // the results.
    let (_dir, pattern) = logfmt_file();
    let _profiler = dhat::Profiler::new_heap();

    let ast = Parser::parse(&text).expect("query must parse");
    let now: DateTime<Utc> = NOW.parse().expect("instant");
    let query = Query::new(ast)
        .with_start(Some(now - TimeDelta::seconds(LINES as i64)))
        .with_end(Some(now))
        .with_step(step);

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let batches = ctx
        .execute_logical_plan(plan(&Catalog::files(&pattern), &query)?)
        .await?
        .collect()
        .await?;

    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    eprintln!("{text}: {rows} rows");
    Ok(())
}
