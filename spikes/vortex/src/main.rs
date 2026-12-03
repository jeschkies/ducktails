//! Is Vortex faster than Parquet for *logs*?
//!
//! Vortex claims 7.6× scan and 67× random access over Parquet. Those numbers
//! come from ClickBench and TPC-H, which are wide tables of small values. A log
//! table is the opposite shape: one fat string column that holds nearly every
//! byte, a timestamp, and a couple of small stream labels. This writes that
//! shape to both formats and runs the two queries ducktails actually plans — a
//! line filter and a group-by — through the same DataFusion.
//!
//!     cargo run --release -- [rows]
//!
//! Both arms use DataFusion 56, so the only thing that differs is the format.

use std::sync::Arc;
use std::time::Instant;

use arrow::array::{RecordBatch, StringArray, TimestampNanosecondArray};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::prelude::{SessionContext, SessionConfig};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;

const ROWS: usize = 200_000;
const RUNS: usize = 5;

/// The benchmark fixture from ducktails, as a table: a logfmt line per row, with
/// the values that vary in the same places.
///
/// `entropy` appends a high-entropy tail to every line. Real logs are templated,
/// which is what a dictionary or FSST-style encoding feeds on, so the question
/// is how much of any win survives when the bytes do not repeat.
fn batches(rows: usize, entropy: bool) -> Vec<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![
        Field::new(
            "timestamp",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            false,
        ),
        Field::new("line", DataType::Utf8, false),
        Field::new("service", DataType::Utf8, false),
    ]));

    // One batch per 8192 rows, as a scan would produce.
    let mut out = Vec::new();
    let start = 1_796_000_000_000_000_000_i64;
    for chunk in (0..rows).collect::<Vec<_>>().chunks(8192) {
        let mut times = Vec::with_capacity(chunk.len());
        let mut lines = Vec::with_capacity(chunk.len());
        let mut services = Vec::with_capacity(chunk.len());

        for &i in chunk {
            let level = if i % 10 == 0 { "error" } else { "info" };
            let service = ["api", "worker", "web"][i % 3];
            times.push(start + (i as i64) * 1_000_000_000);
            let mut line = format!(
                "level={level} service={service} caller=handler.go:{i} \
                 msg=\"request {i} completed in a reasonable time\" status=200 duration=12ms"
            );
            if entropy {
                // xorshift, so the tail is incompressible without a dependency.
                let mut state = (i as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
                line.push_str(" trace=");
                for _ in 0..32 {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    line.push(char::from(b'a' + (state % 26) as u8));
                }
            }
            lines.push(line);
            services.push(service);
        }

        out.push(
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(TimestampNanosecondArray::from(times)),
                    Arc::new(StringArray::from(lines)),
                    Arc::new(StringArray::from(services)),
                ],
            )
            .expect("batch"),
        );
    }
    out
}

fn write_parquet(
    path: &str,
    batches: &[RecordBatch],
    compression: Compression,
) -> std::io::Result<u64> {
    let file = std::fs::File::create(path)?;
    let properties = WriterProperties::builder()
        .set_compression(compression)
        .build();
    let mut writer =
        ArrowWriter::try_new(file, batches[0].schema(), Some(properties)).expect("writer");
    for batch in batches {
        writer.write(batch).expect("write");
    }
    writer.close().expect("close");
    Ok(std::fs::metadata(path)?.len())
}

/// The rows without the header, since a column's name carries the table alias
/// — `count(length(p.line))` against `count(length(v.line))` — and the values
/// are what has to match.
fn without_header(rendered: &str) -> String {
    rendered
        .lines()
        .skip(3)
        .map(str::trim_end)
        .collect::<Vec<_>>()
        .join("\n")
}

/// User CPU time so far, across every thread of the process.
///
/// Wall time alone cannot tell a faster scan from a wider one: a format whose
/// reader spawns its own threads looks quick while burning more CPU, and
/// DataFusion's `target_partitions` does not constrain it.
fn cpu_ms() -> f64 {
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) };
    usage.ru_utime.tv_sec as f64 * 1e3
        + usage.ru_utime.tv_usec as f64 / 1e3
        + usage.ru_stime.tv_sec as f64 * 1e3
        + usage.ru_stime.tv_usec as f64 / 1e3
}

/// Best of `RUNS`, so a cold page cache or a scheduler hiccup does not decide
/// the answer.
async fn time(ctx: &SessionContext, sql: &str) -> (f64, String) {
    let mut best = f64::MAX;
    let mut answer = String::new();
    for _ in 0..RUNS {
        let at = Instant::now();
        let result = ctx
            .sql(sql)
            .await
            .expect("sql")
            .collect()
            .await
            .expect("run");
        best = best.min(at.elapsed().as_secs_f64() * 1e3);
        // The rendered rows, so the two formats are compared on what they
        // answered and not merely on how many rows they answered with — a
        // `count(*)` is one row whether it counted everything or nothing.
        answer = arrow::util::pretty::pretty_format_batches(&result)
            .expect("render")
            .to_string();
    }
    (best, answer)
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let rows: usize = std::env::args()
        .nth(1)
        .and_then(|n| n.parse().ok())
        .unwrap_or(ROWS);

    let dir = std::env::temp_dir().join("vortex-spike");
    std::fs::create_dir_all(&dir).expect("tempdir");
    let zstd = dir.join("zstd.parquet").to_string_lossy().into_owned();
    let plain = dir.join("plain.parquet").to_string_lossy().into_owned();
    let vortex = dir.join("logs.vortex").to_string_lossy().into_owned();

    let entropy = std::env::args().any(|arg| arg == "--entropy");
    let batches = batches(rows, entropy);
    if entropy {
        println!("with an incompressible tail on every line");
    }
    // Two Parquet arms: compression is the obvious confounder, since a scan that
    // decompresses pays for it and one that does not, does not.
    let zstd_bytes = write_parquet(
        &zstd,
        &batches,
        Compression::ZSTD(ZstdLevel::default()),
    )
    .expect("parquet");
    let plain_bytes =
        write_parquet(&plain, &batches, Compression::UNCOMPRESSED).expect("parquet");
    let vortex_bytes = write_vortex(&vortex, &batches).await;

    println!("{rows} rows");
    for (name, bytes) in [
        ("parquet, zstd", zstd_bytes),
        ("parquet, plain", plain_bytes),
        ("vortex", vortex_bytes),
    ] {
        println!(
            "  {name:<16}{bytes:>10} bytes  ({:.2}x the zstd one)",
            bytes as f64 / zstd_bytes as f64
        );
    }

    // The factory has to be in the state the context is built from: it is what
    // `STORED AS vortex` looks up.
    // Two registrations, because `STORED AS vortex` resolves in two steps: the
    // table factory by name, which then looks the file format up by extension.
    let mut state = datafusion::execution::SessionStateBuilder::new()
        .with_config(
            SessionConfig::new()
                .with_target_partitions(1)
                // Off by default, which is the whole difference on a line
                // filter: without it the scan materialises every string and a
                // `FilterExec` above it does the work, where Vortex's own scan
                // takes the predicate. Turning it on is what makes the two arms
                // comparable.
                .set_bool("datafusion.execution.parquet.pushdown_filters", true),
        )
        .with_default_features()
        .with_table_factory(
            "VORTEX".to_string(),
            Arc::new(datafusion::datasource::listing_table_factory::ListingTableFactory::new()),
        )
        .build();
    state
        .register_file_format(Arc::new(vortex_datafusion::VortexFormatFactory::new()), true)
        .expect("register the vortex format");
    let ctx = SessionContext::new_with_state(state);

    for (table, path) in [("p", &zstd), ("u", &plain)] {
        ctx.sql(&format!(
            "CREATE EXTERNAL TABLE {table} STORED AS parquet LOCATION '{path}'"
        ))
        .await
        .unwrap_or_else(|e| panic!("register {table}: {e}"));
    }
    ctx.sql(&format!(
        "CREATE EXTERNAL TABLE v STORED AS vortex LOCATION '{vortex}'"
    ))
    .await
    .expect("register vortex");

    // Where does each arm put the filter? A scan that prunes is a different
    // thing from a scan that materialises everything and filters afterwards.
    for table in ["p", "u", "v"] {
        let explain = ctx
            .sql(&format!(
                "EXPLAIN SELECT count(*) FROM {table} WHERE line LIKE '%level=error%'"
            ))
            .await
            .expect("explain")
            .collect()
            .await
            .expect("explain");
        let text = arrow::util::pretty::pretty_format_batches(&explain).expect("render");
        let text = text.to_string();
        let physical: Vec<&str> = text
            .lines()
            .filter(|line| line.contains("Exec") || line.contains("DataSource"))
            .collect();
        println!("\n  {table}: {}", physical.join("\n     "));
    }

    let queries = [
        ("line filter   ", "SELECT count(*) FROM {} WHERE line LIKE '%level=error%'"),
        // Selectivity: if the win comes from not materialising rows the filter
        // rejects, a predicate matching nothing should be fastest and one
        // matching everything should be slowest.
        ("  matches 0%  ", "SELECT count(*) FROM {} WHERE line LIKE '%no-such-thing%'"),
        ("  matches 100%", "SELECT count(*) FROM {} WHERE line LIKE '%level=%'"),
        // The same filter against a narrow column, where materialising is cheap
        // whatever the format.
        ("label filter  ", "SELECT count(*) FROM {} WHERE service = 'api'"),
        // The FSST kernel only pushes `prefix%` and `%needle%` down to the
        // compressed codes, and refuses case-insensitive patterns outright. If
        // the win comes from that DFA, these two should fall back to decoding
        // and land near Parquet.
        (" suffix only  ", "SELECT count(*) FROM {} WHERE line LIKE '%duration=12ms'"),
        (" ignoring case", "SELECT count(*) FROM {} WHERE line ILIKE '%LEVEL=ERROR%'"),
        ("count by label", "SELECT service, count(*) FROM {} GROUP BY service ORDER BY service"),
        ("scan the line ", "SELECT count(length(line)) FROM {}"),
        ("one row       ", "SELECT line FROM {} WHERE timestamp = '2026-11-28T00:00:00Z'"),
    ];

    // `--only <table>` runs one arm, so an external timer can compare CPU time
    // against wall time: a scan using threads of its own would show the two
    // diverging, which `target_partitions=1` does not constrain.
    if let Some(only) = std::env::args()
        .skip_while(|arg| arg != "--only")
        .nth(1)
    {
        let sql = format!("SELECT count(*) FROM {only} WHERE line LIKE '%level=error%'");
        // Warm, then measure wall and CPU over the same twenty runs.
        let _ = time(&ctx, &sql).await;
        let (wall, cpu) = (Instant::now(), cpu_ms());
        for _ in 0..20 {
            ctx.sql(&sql).await.expect("sql").collect().await.expect("run");
        }
        let wall = wall.elapsed().as_secs_f64() * 1e3 / 20.0;
        let cpu = (cpu_ms() - cpu) / 20.0;
        println!("  {only}: {wall:.2} ms wall, {cpu:.2} ms cpu  ({:.1} threads' worth)", cpu / wall);
        return;
    }

    println!(
        "\n  {:<16}{:>11}{:>12}{:>11}{:>10}",
        "query", "pq zstd", "pq plain", "vortex", "vs plain"
    );
    for (name, sql) in queries {
        let (parquet_ms, from_parquet) = time(&ctx, &sql.replace("{}", "p")).await;
        let (plain_ms, _) = time(&ctx, &sql.replace("{}", "u")).await;
        let (vortex_ms, from_vortex) = time(&ctx, &sql.replace("{}", "v")).await;
        assert_eq!(
            without_header(&from_parquet),
            without_header(&from_vortex),
            "{name}: the formats disagree about the answer\nparquet:\n{from_parquet}\nvortex:\n{from_vortex}"
        );
        println!(
            "  {name:<16}{parquet_ms:>8.2} ms{plain_ms:>9.2} ms{vortex_ms:>8.2} ms{:>9.2}x",
            plain_ms / vortex_ms
        );
    }
}

/// Writes the same batches as a Vortex file, through its own session.
async fn write_vortex(path: &str, batches: &[RecordBatch]) -> u64 {
    use vortex::VortexSessionDefault;
    use vortex::array::stream::ArrayStreamAdapter;
    use vortex::arrow::convert::from_arrow_batch;
    use vortex::file::WriteOptionsSessionExt;
    use vortex::session::VortexSession;

    let session = VortexSession::default();
    let arrays: Vec<_> = batches
        .iter()
        .map(|batch| from_arrow_batch(batch, false).expect("convert"))
        .collect();
    let dtype = arrays[0].dtype().clone();
    let stream = ArrayStreamAdapter::new(dtype, futures::stream::iter(arrays.into_iter().map(Ok)));

    let mut file = tokio::fs::File::create(path).await.expect("create");
    session
        .write_options()
        .write(&mut file, stream)
        .await
        .expect("write vortex");

    std::fs::metadata(path).expect("metadata").len()
}

