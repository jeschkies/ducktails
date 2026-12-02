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
fn batches(rows: usize) -> Vec<RecordBatch> {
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
            lines.push(format!(
                "level={level} service={service} caller=handler.go:{i} \
                 msg=\"request {i} completed in a reasonable time\" status=200 duration=12ms"
            ));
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

    let batches = batches(rows);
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
        .with_config(SessionConfig::new().with_target_partitions(1))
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

    let queries = [
        ("line filter   ", "SELECT count(*) FROM {} WHERE line LIKE '%level=error%'"),
        ("count by label", "SELECT service, count(*) FROM {} GROUP BY service ORDER BY service"),
        ("scan the line ", "SELECT count(length(line)) FROM {}"),
        ("one row       ", "SELECT line FROM {} WHERE timestamp = '2026-11-28T00:00:00Z'"),
    ];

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
