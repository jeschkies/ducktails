//! The Loki path end to end, minus the index: real chunks through `ChunkScan`.
//!
//! No existing test reaches `ChunkScan` — it needs a gateway to be asked for
//! refs — so this stands in a provider that hands it a list of them. The answers
//! are pinned in `tests/fixtures/chunks-golden.txt`, one digest per query, so a
//! change to how stream labels are stored or how series are keyed has to give
//! the same answers or say why not.
//!
//! `UPDATE_GOLDEN=1 cargo test --test chunks` rewrites the file.

use std::fmt::Write as _;
use std::sync::Arc;

use async_trait::async_trait;
use base64::Engine as _;
use chrono::{DateTime, TimeDelta};
use datafusion::arrow::array::AsArray;
use datafusion::arrow::datatypes::{SchemaRef, TimestampNanosecondType};
use datafusion::catalog::{Session, TableProvider};
use datafusion::datasource::TableType;
use datafusion::error::Result;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{SessionConfig, SessionContext};
use ducktails::catalog::Catalog;
use ducktails::chunk::decode;
use ducktails::chunk_exec::ChunkScan;
use ducktails::chunk_store::ChunkStore;
use ducktails::loki_table::{loki_schema, selector};
use ducktails::output::{ResultKind, json_result};
use ducktails::parser::Parser;
use ducktails::plan::plan;
use ducktails::proto::indexgatewaypb::ChunkRef;
use ducktails::query::Query;
use serde_json::Value;
use tempfile::{TempDir, tempdir};

/// 2377 entries over 2024-01-01, 9 stream labels and per-entry structured
/// metadata, written by Loki's own benchmark generator.
const CHUNK: &[u8] = include_bytes!("fixtures/loki-chunk-metadata.bin");
const GOLDEN: &str = include_str!("fixtures/chunks-golden.txt");

/// Copies under distinct keys: enough for several chunks per partition.
const COPIES: usize = 3;

#[derive(Debug)]
struct Chunks {
    store: ChunkStore,
    refs: Vec<ChunkRef>,
    labels: Arc<Vec<String>>,
    schema: SchemaRef,
    partitions: usize,
    /// What a `LokiTable` would have asked the index, one per scan.
    asked: Arc<std::sync::Mutex<Vec<String>>>,
}

#[async_trait]
impl TableProvider for Chunks {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    /// As `LokiTable` answers: the index narrows by chunk, so a filter still has
    /// rows to reject above the scan.
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.asked
            .lock()
            .expect("lock")
            .push(selector(&self.labels, filters));
        Ok(Arc::new(ChunkScan::new(
            self.store.clone(),
            self.refs.clone(),
            Arc::clone(&self.labels),
            self.schema(),
            projection,
            self.partitions,
        )?))
    }
}

struct Fixture {
    _dir: TempDir,
    catalog: Catalog,
    window: (i64, i64),
    asked: Arc<std::sync::Mutex<Vec<String>>>,
}

fn fixture(partitions: usize) -> Fixture {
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
        let leaf = base64::engine::general_purpose::STANDARD.encode("1:2:3");
        let path = dir
            .path()
            .join(format!("fake/{:x}/{leaf}", chunk.fingerprint));
        std::fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
        std::fs::write(path, CHUNK).expect("write chunk");
        refs.push(chunk);
    }

    let store = ChunkStore::open(&format!("file://{}", dir.path().display())).expect("store");
    let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
    let table = Chunks {
        asked: Arc::clone(&asked),
        store,
        refs,
        schema: loki_schema(&labels),
        labels: Arc::new(labels),
        partitions,
    };

    Fixture {
        catalog: Catalog::from_provider("chunks", Arc::new(table), true),
        _dir: dir,
        window,
        asked,
    }
}

/// The answer as Loki's API would give it, or the error as text.
async fn answer(fixture: &Fixture, text: &str, kind: ResultKind, step: Option<TimeDelta>) -> Value {
    let ast = Parser::parse(text).expect("parses");
    let (from, to) = fixture.window;
    let mut query = Query::new(ast).with_end(Some(DateTime::from_timestamp_nanos(to)));
    if let Some(step) = step {
        query = query
            .with_start(Some(DateTime::from_timestamp_nanos(from)))
            .with_step(Some(step.to_std().expect("positive")));
    }

    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(2));
    let run = async {
        let plan = plan(&fixture.catalog, &query)?;
        ctx.execute_logical_plan(plan).await?.collect().await
    };
    match run.await {
        Ok(batches) => json_result(kind, &batches).expect("renders")["data"]["result"].clone(),
        Err(e) => Value::String(format!("error: {e}")),
    }
}

/// The same value with every object's keys in sorted order, so a digest says
/// what the labels *are* and not what order they were found in.
fn sorted(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut entries: Vec<_> = map.iter().map(|(k, v)| (k.clone(), sorted(v))).collect();
            entries.sort_by(|a, b| a.0.cmp(&b.0));
            Value::Object(entries.into_iter().collect())
        }
        Value::Array(items) => Value::Array(items.iter().map(sorted).collect()),
        other => other.clone(),
    }
}

/// FNV-1a: stable across Rust versions, unlike `DefaultHasher`.
fn fnv(text: &str) -> u64 {
    text.bytes().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

/// Order-free: which streams or series there are, and what each holds. Sorting
/// the *entries* of a stream as well would hide a wrong order inside one, so
/// those are kept as they came.
fn canonical(result: &Value) -> (usize, usize, u64) {
    let Value::Array(items) = result else {
        return (0, 0, fnv(&result.to_string()));
    };
    let mut rendered: Vec<String> = items.iter().map(|i| sorted(i).to_string()).collect();
    rendered.sort();
    let points: usize = items
        .iter()
        .map(|item| {
            item["values"]
                .as_array()
                .map_or(1, |values| values.len().max(1))
        })
        .sum();
    (items.len(), points, fnv(&rendered.join("\n")))
}

const LOGS: &[&str] = &[
    "{}",
    r#"{env="staging"}"#,
    r#"{env="prod"}"#,
    r#"{env!="staging"}"#,
    r#"{env=~"stag.*"}"#,
    r#"{service_name="syslog", region="us-east-1"}"#,
    r#"{} |= "systemd""#,
    r#"{} != "systemd""#,
    r#"{} | level="error""#,
    r#"{} | trace_id=~".+""#,
    r#"{env="staging"} | detected_level="info""#,
    // Pipeline filters on stream labels, which are columns of their own type.
    r#"{} | env="staging""#,
    r#"{} | pod=~"pod-2.*""#,
    r#"{} | region!="eu-west-1""#,
    r#"{} | namespace="namespace-34" | level="error""#,
    r#"{env="staging"} | pod=~"pod-2.*""#,
    r#"{} | pod!~"pod-1.*" | region="us-east-1""#,
];

const INSTANT: &[&str] = &[
    "count_over_time({}[24h])",
    r#"count_over_time({env="staging"}[24h])"#,
    r#"count_over_time({env="prod"}[24h])"#,
    "sum(count_over_time({}[24h]))",
    "sum by (env) (count_over_time({}[24h]))",
    "sum by (level) (count_over_time({}[24h]))",
    "sum by (env, level) (count_over_time({}[24h]))",
    "sum without (pod) (count_over_time({}[24h]))",
    "sum without (pod, level) (count_over_time({}[24h]))",
    "avg by (env) (count_over_time({}[24h]))",
    "avg by (level) (count_over_time({}[24h]))",
    "count by (env) (count_over_time({}[24h]))",
    "count by (level) (count_over_time({}[24h]))",
    "count(count_over_time({}[24h]))",
    "min by (level) (count_over_time({}[24h]))",
    "max by (level) (count_over_time({}[24h]))",
    "max without (pod) (count_over_time({}[24h]))",
    "rate({}[24h])",
    "bytes_over_time({}[24h])",
];

const STEPPED: &[&str] = &[
    "count_over_time({}[1h])",
    "sum by (level) (count_over_time({}[1h]))",
    "sum by (env) (count_over_time({}[1h]))",
    "sum without (pod) (count_over_time({}[1h]))",
];

async fn digests(partitions: usize) -> String {
    let fixture = fixture(partitions);
    let mut out = String::new();

    for query in LOGS {
        let (series, points, hash) =
            canonical(&answer(&fixture, query, ResultKind::Logs, None).await);
        writeln!(out, "logs | {query} | {series} | {points} | {hash:016x}").expect("string");
    }
    for query in INSTANT {
        let (series, points, hash) =
            canonical(&answer(&fixture, query, ResultKind::Samples, None).await);
        writeln!(out, "instant | {query} | {series} | {points} | {hash:016x}").expect("string");
    }
    for query in STEPPED {
        let step = Some(TimeDelta::minutes(20));
        let (series, points, hash) =
            canonical(&answer(&fixture, query, ResultKind::Matrix, step).await);
        writeln!(out, "stepped | {query} | {series} | {points} | {hash:016x}").expect("string");
    }
    out
}

#[tokio::test]
async fn chunk_answers_match_the_golden_file() {
    let got = digests(2).await;

    if std::env::var_os("UPDATE_GOLDEN").is_some() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/chunks-golden.txt"
        );
        std::fs::write(path, &got).expect("write golden");
        return;
    }

    assert_eq!(
        got, GOLDEN,
        "the answers changed; diff against the golden file"
    );
}

/// Two partitions and one must agree: a stream label is a per-chunk constant, so
/// merging batches from different chunks has to keep each row's own value.
#[tokio::test]
async fn partitioning_does_not_change_the_answers() {
    assert_eq!(digests(1).await, digests(3).await);
}

/// Prints one answer, for working out what a digest disagrees about.
#[tokio::test]
async fn dump() {
    let Ok(query) = std::env::var("DUMP") else {
        return;
    };
    let kind = match std::env::var("KIND").as_deref() {
        Ok("logs") => ResultKind::Logs,
        _ => ResultKind::Samples,
    };
    let result = answer(&fixture(1), &query, kind, None).await;
    let mut rendered: Vec<String> = result
        .as_array()
        .map(|items| items.iter().map(Value::to_string).collect())
        .unwrap_or_default();
    rendered.sort();
    println!("{}", rendered.join("\n"));
}

/// A selector has to reach the index as a matcher, or the index refuses it: a
/// scan with none is "every chunk ever". The column a label lives in decides
/// what type the planner coerces its literal to, so this goes through the real
/// planner rather than building the filter by hand.
#[tokio::test]
async fn selectors_reach_the_index_as_matchers() {
    let fixture = fixture(1);
    answer(
        &fixture,
        r#"{env="staging", region="us-east-1"} |= "systemd""#,
        ResultKind::Logs,
        None,
    )
    .await;
    answer(
        &fixture,
        r#"count_over_time({service_name="syslog"}[1h])"#,
        ResultKind::Samples,
        None,
    )
    .await;

    let asked = fixture.asked.lock().expect("lock").clone();
    assert_eq!(
        asked,
        vec![
            r#"{env="staging",region="us-east-1"}"#.to_string(),
            r#"{service_name="syslog"}"#.to_string(),
        ]
    );
}
