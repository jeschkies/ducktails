use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use clap::error::ErrorKind;
use clap::{CommandFactory, Parser as ClapParser, ValueEnum};
use datafusion::arrow::array::{Array, AsArray};
use datafusion::arrow::datatypes::TimestampNanosecondType;
use datafusion::error::Result;
use datafusion::execution::context::SessionContext;
use datafusion::logical_expr::{LogicalPlan, col};
use ducktails::catalog::Catalog;
use ducktails::output::{Format, ResultKind, write_result};
use ducktails::parser::{Expr, Parser};
use ducktails::plan::{plan, plan_newest};
use ducktails::querier;
use ducktails::query::{Direction, Query};
use ducktails::server;
use ducktails::table::{LINE, TIMESTAMP, is_label};
use ducktails::units::parse_duration;

/// jemalloc rather than glibc's malloc. A query fans out over every core and
/// frees what it built when it ends; glibc keeps that in per-thread arenas
/// and, with queries overlapping, never gives it back. Measured on a ten minute
/// `count_over_time`: 2.2 GB resident after a burst of eight queries, 238 MB
/// once `malloc_trim` ran. jemalloc's background thread returns it on its own.
#[cfg(all(feature = "jemalloc", not(target_env = "msvc")))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// Like DuckDB but for logs.
///
/// Subcommands rather than DuckDB's bare `FILENAME SQL`, because serving is not
/// a query — `logcli query` is the closer model, and the point of serving is
/// Loki compatibility.
#[derive(ClapParser, Debug)]
#[command(version, about, long_about = None)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(clap::Subcommand, Debug)]
enum Command {
    /// Run a LogQL query and print the result
    Query(QueryArgs),
    /// Serve a subset of Loki's HTTP API
    Serve(ServeArgs),
    /// Answer queries as a worker on Loki's query-scheduler
    Querier(QuerierArgs),
    /// Write a catalog's lines as one Parquet file, for the Parquet catalog to read
    Export(ExportArgs),
}

#[derive(clap::Args, Debug)]
struct QueryArgs {
    /// Log file or glob to read; use /dev/stdin for a pipe
    #[arg(value_name = "FILENAME", value_parser = parse_source)]
    source: String,

    /// LogQL query, e.g. '{job="app"} |= "error"'
    #[arg(value_name = "LOGQL")]
    query: String,

    /// Start of the query window, exclusive, RFC3339
    ///
    /// Unset reads from the beginning of the data, which is what pointing at a
    /// file usually means — unlike `logcli`, whose `--since=1h` default suits a
    /// store that holds live data.
    #[arg(long, value_name = "RFC3339")]
    from: Option<DateTime<Utc>>,

    /// End of the query window, inclusive, and the instant a metric query is
    /// evaluated at, RFC3339
    ///
    /// Unset reads to the end of the data. For a metric query that resolves to
    /// the newest line rather than to wall-clock now, which is where this parts
    /// ways with `logcli instant-query --now`: a file can be arbitrarily old,
    /// and "now" would then select nothing.
    #[arg(long, visible_alias = "now", value_name = "RFC3339")]
    to: Option<DateTime<Utc>>,

    /// Evaluate a metric query at every step across the window, rather than once
    /// at `--to`. A duration, or a bare number of seconds
    #[arg(long, value_name = "DURATION", value_parser = parse_step)]
    step: Option<Duration>,

    /// Maximum number of lines to return
    #[arg(long, default_value_t = 100)]
    limit: usize,

    /// Return the oldest lines first instead of the newest
    #[arg(long)]
    forward: bool,

    /// How to render the result
    #[arg(short, long, value_enum, default_value_t = Output::Table)]
    output: Output,
}

#[derive(clap::Args, Debug)]
struct ServeArgs {
    /// Log file or glob to read; use /dev/stdin for a pipe
    #[arg(value_name = "FILENAME", value_parser = parse_source)]
    source: String,

    /// Address to listen on; 3100 is Loki's, so a Grafana datasource needs no
    /// special casing
    #[arg(long, default_value = "0.0.0.0:3100")]
    listen: String,
}

/// A querier serves nothing: the scheduler hands it work over gRPC and the
/// answer goes to the frontend that asked. `--listen` is there for a readiness
/// probe and for poking at it by hand, which is the only HTTP traffic a querier
/// in this topology ever sees.
#[derive(clap::Args, Debug)]
struct QuerierArgs {
    /// Log file or glob, Parquet URL, or anything else `Catalog` can open
    #[arg(value_name = "SOURCE", value_parser = parse_source)]
    source: String,

    /// `host:port` of Loki's query-scheduler
    #[arg(long, value_name = "HOST:PORT")]
    scheduler_address: String,

    /// How many queries to run at once; the scheduler gives each connection one
    /// query at a time, so this is how many connections to open
    #[arg(long, default_value_t = 4)]
    max_concurrent: usize,

    /// How the scheduler names this querier; defaults to the hostname, as
    /// Loki's own querier does
    #[arg(long, value_name = "ID")]
    querier_id: Option<String>,

    /// Also serve the HTTP API, for a readiness probe or a direct query
    #[arg(long, value_name = "ADDR")]
    listen: Option<String>,
}

#[derive(clap::Args, Debug)]
struct ExportArgs {
    /// Anything `Catalog` can open; `loki://…?chunks=…` is the usual one
    #[arg(value_name = "SOURCE", value_parser = parse_source)]
    source: String,

    /// The Parquet file to write
    #[arg(value_name = "FILE")]
    file: std::path::PathBuf,

    /// Start of the window, exclusive, RFC3339
    #[arg(long, value_name = "RFC3339")]
    from: DateTime<Utc>,

    /// End of the window, inclusive, RFC3339
    #[arg(long, value_name = "RFC3339")]
    to: DateTime<Utc>,

    /// Structured metadata keys to write as columns; every key in the window if
    /// unset. A key that is also a stream label is written as `<key>_extracted`,
    /// as Loki names it
    #[arg(long, value_delimiter = ',', value_name = "KEY,...")]
    metadata: Option<Vec<String>>,

    /// Columns to sort by, most significant first. The order is the layout: it
    /// decides which row groups a filter can skip. `timestamp` is the default
    /// because every query has a window, so every query can skip by time; a
    /// leading label would also skip by selector but scatter each window
        #[arg(long, value_delimiter = ',', default_value = "timestamp")]
    sort_by: Vec<String>,

    /// Rows per row group, the unit that statistics pruning skips
    #[arg(long, default_value_t = 131_072)]
    row_group_rows: usize,
}

/// The formats `--output` accepts. A separate enum from `output::Format` so the
/// library keeps its distance from clap.
#[derive(Debug, Clone, Copy, ValueEnum)]
enum Output {
    /// A table to read in a terminal
    Table,
    /// Prometheus' HTTP API response shape, which Loki's API mirrors
    Json,
}

impl From<Output> for Format {
    fn from(output: Output) -> Self {
        match output {
            Output::Table => Format::Table,
            Output::Json => Format::Json,
        }
    }
}

/// Loki takes a step as a duration or as a bare number of seconds, and so does
/// this.
fn parse_step(value: &str) -> Result<Duration, String> {
    if let Ok(seconds) = value.parse::<f64>() {
        return Duration::try_from_secs_f64(seconds).map_err(|e| e.to_string());
    }
    parse_duration(value).ok_or_else(|| format!("{value:?} is not a duration"))
}

/// Rejects a FILENAME we already know we cannot use, before anything is opened.
///
/// Runs during argument parsing, so a bad value is reported by clap in the same
/// format as a bad LOGQL — see `Cli::command().error(..)` below.
fn parse_source(s: &str) -> Result<String, String> {
    if s.trim().is_empty() {
        return Err("must not be empty".to_string());
    }

    // Deliberately no existence check: `/var/log/*.log` is a valid source and
    // not a path that exists, and `/dev/stdin` is not a regular file. Whatever
    // resolves the glob is the only thing that can report "no such file".
    Ok(s.to_string())
}

/// Runs the plan and prints the matching lines.
///
/// Separated from `main` so the body can use `?`: everything in here is a
/// *runtime* failure (a missing file, an invalid regex), which exits 1 —
/// unlike a malformed argument, which clap reports and exits 2.
async fn run(
    ctx: &SessionContext,
    logical_plan: LogicalPlan,
    args: &QueryArgs,
    kind: ResultKind,
) -> Result<()> {
    let frame = ctx.execute_logical_plan(logical_plan).await?;

    let results = match kind {
        // Both carry the series as columns, so they order the same way.
        ResultKind::Samples | ResultKind::Matrix => {
            // Ordered by the series key — whatever this catalog calls its labels
            // — so repeated runs agree. A catalog with none yields one series,
            // and `sort_by` wants at least one expression.
            let series: Vec<_> = frame
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .filter(|name| is_label(name))
                .map(col)
                .collect();

            // Then by instant, so a matrix reads in time order within a series.
            let order: Vec<_> = series.into_iter().chain([col(TIMESTAMP)]).collect();
            frame.sort_by(order)?.collect().await?
        }
        ResultKind::Logs => {
            // The plan already ordered and cut these, so there is nothing to do
            // here but choose the columns.
            match args.output {
                // A table of log lines is read by a person, and a column of
                // identical paths beside every line is just noise.
                Output::Table => frame.select_columns(&[LINE])?,
                // The JSON shape needs the stream labels and the instant, so it
                // gets every column.
                Output::Json => frame,
            }
            .collect()
            .await?
        }
    };

    write_result(
        &mut std::io::stdout().lock(),
        args.output.into(),
        kind,
        &results,
    )
}

/// The newest timestamp in `source`, for a metric query given no `--to`.
///
/// An empty source has no newest line, so wall-clock now stands in; the query
/// then selects nothing, which is the honest answer.
async fn newest_timestamp(ctx: &SessionContext, catalog: &Catalog) -> Result<DateTime<Utc>> {
    let batches = ctx
        .execute_logical_plan(plan_newest(catalog)?)
        .await?
        .collect()
        .await?;

    let newest = batches
        .first()
        .map(|batch| batch.column(0).as_primitive::<TimestampNanosecondType>())
        .filter(|column| !column.is_empty() && !column.is_null(0))
        .map(|column| column.value(0));

    Ok(newest
        .map(DateTime::from_timestamp_nanos)
        .unwrap_or_else(Utc::now))
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();

    let result = match &cli.command {
        Command::Query(args) => run_query(args).await,
        Command::Serve(args) => serve(args).await,
        Command::Querier(args) => querier(args).await,
        Command::Export(args) => export(args).await,
    };

    if let Err(e) = result {
        eprintln!("ducktails: {e}");
        std::process::exit(1);
    }
}

async fn run_query(args: &QueryArgs) -> Result<()> {
    // A bad query or an unsupported label is a usage error: clap's format, exit 2.
    let expr = match Parser::parse(&args.query) {
        Ok(expr) => expr,
        Err(e) => Cli::command().error(ErrorKind::ValueValidation, e).exit(),
    };

    // Opening the catalog may list an object store or read file metadata, which
    // is why it is the one step before planning that can fail at runtime.
    let ctx = SessionContext::new();
    let catalog = Catalog::open(&args.source, &ctx.state()).await?;

    let kind = match (&expr, args.step) {
        (Expr::Log(_), _) => ResultKind::Logs,
        (Expr::Metric(_), None) => ResultKind::Samples,
        (Expr::Metric(_), Some(_)) => ResultKind::Matrix,
    };

    // Only a metric query needs a concrete instant, and resolving the default
    // reads the data, so it is not worth doing for a log query.
    let end = match (args.to, kind) {
        (Some(to), _) => Some(to),
        (None, ResultKind::Logs) => None,
        // Both metric shapes need a concrete instant to look back from.
        (None, _) => Some(newest_timestamp(&ctx, &catalog).await?),
    };

    let query = Query::new(expr)
        .with_start(args.from)
        .with_end(end)
        .with_limit(Some(args.limit))
        .with_direction(match args.forward {
            true => Direction::Forward,
            false => Direction::Backward,
        })
        .with_step(args.step);

    let logical_plan = match plan(&catalog, &query) {
        Ok(logical_plan) => logical_plan,
        Err(e) => Cli::command().error(ErrorKind::ValueValidation, e).exit(),
    };

    run(&ctx, logical_plan, args, kind).await
}

/// Loki names a querier after its host, and so does this: the scheduler logs it
/// and queues against it, so it wants to be stable and recognisable.
fn querier_id(args: &QuerierArgs) -> String {
    args.querier_id
        .clone()
        .or_else(|| std::env::var("HOSTNAME").ok())
        .filter(|id| !id.is_empty())
        .unwrap_or_else(|| "ducktails".to_string())
}

async fn querier(args: &QuerierArgs) -> Result<()> {
    let ctx = SessionContext::new();
    let catalog = Catalog::open(&args.source, &ctx.state()).await?;
    let api = std::sync::Arc::new(server::Api::new(ctx, catalog));

    let worker = querier::Worker {
        scheduler: args.scheduler_address.clone(),
        concurrency: args.max_concurrent,
        querier_id: querier_id(args),
    };

    // The HTTP API is off unless asked for: nothing in a scheduler topology
    // calls it, and a port nobody calls is a port to explain.
    match &args.listen {
        None => querier::run(worker, api).await,
        Some(listen) => {
            let serving = server::serve(listen, Arc::clone(&api));
            let querying = querier::run(worker, api);
            tokio::try_join!(serving, querying).map(|_| ())
        }
    }
}

async fn serve(args: &ServeArgs) -> Result<()> {
    let ctx = SessionContext::new();
    let catalog = Catalog::open(&args.source, &ctx.state()).await?;

    server::serve(&args.listen, Arc::new(server::Api::new(ctx, catalog))).await
}

async fn export(args: &ExportArgs) -> Result<()> {
    let ctx = SessionContext::new();
    let catalog = Catalog::open(&args.source, &ctx.state()).await?;

    let layout = ducktails::export::Layout {
        from: args.from,
        to: args.to,
        metadata: args.metadata.clone(),
        sort_by: args.sort_by.clone(),
        row_group_rows: args.row_group_rows,
    };

    let started = std::time::Instant::now();
    let rows = ducktails::export::parquet(&ctx, &catalog, &args.file, &layout).await?;
    let bytes = std::fs::metadata(&args.file).map(|m| m.len()).unwrap_or(0);
    eprintln!(
        "wrote {rows} rows to {} ({:.0} MB) in {:.0?}",
        args.file.display(),
        bytes as f64 / 1e6,
        started.elapsed()
    );
    Ok(())
}
