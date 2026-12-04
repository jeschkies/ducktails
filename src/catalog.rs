//! Where lines come from.
//!
//! Every catalog presents the same three columns — `timestamp`, `line` and
//! `labels` — plus one column per stream label, so the planner resolves a label
//! the same way whatever it is reading. A catalog that is natively a table gets
//! there with a projection; one with its own query language does the translation
//! inside its `TableProvider`.
//!
//! Opening a catalog may list an object store or read file metadata, so it is
//! async. Planning is not: `plan()` builds a `LogicalPlan` and touches nothing.

use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::catalog::TableProvider;
use datafusion::common::{ScalarValue, TableReference};
use datafusion::datasource::file_format::FileFormat;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::datasource::provider_as_source;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::context::SessionState;
use datafusion::logical_expr::{Expr as DfExpr, LogicalPlanBuilder, cast, col, lit};

use crate::chunk_store::ChunkStore;
use crate::index_gateway::{DEFAULT_TENANT, IndexGateway};
use crate::loki_table::{DEFAULT_LABELS_SINCE, LokiTable};
use crate::table::{LABELS, LINE, LogTable, TIMESTAMP, is_label, labels_type};
use crate::units::parse_duration;

/// A resolved source: a name for `EXPLAIN` output and something to scan.
pub struct Catalog {
    /// Doubles as the table name, so a plan names the source the user gave —
    /// the same read as DuckDB's `SELECT * FROM '/var/log/*.log'`.
    name: String,
    kind: Kind,
}

enum Kind {
    /// Text log files from a path or glob, one line per row.
    Files(Arc<LogTable>),
    /// A Parquet dataset that already has `timestamp` and `line` columns.
    Parquet(Arc<ListingTable>),
    /// Loki's own storage: the index gateway for what to read, and the chunk
    /// store for the reading. Without `?chunks=` there is nowhere to read
    /// from, so the catalog answers the label endpoints and refuses to scan.
    Loki {
        gateway: IndexGateway,
        table: Option<Arc<LokiTable>>,
    },
    /// Any provider, for a caller that has built its own table: a benchmark
    /// over a handful of chunks, say, which has no index to ask.
    Provider {
        table: Arc<dyn datafusion::catalog::TableProvider>,
        provides_labels: bool,
    },
}

impl Catalog {
    /// Text log files, which need nothing resolved.
    pub fn files(pattern: impl Into<String>) -> Self {
        let pattern = pattern.into();
        Self {
            kind: Kind::Files(Arc::new(LogTable::new(pattern.clone()))),
            name: pattern,
        }
    }

    /// A catalog over a provider the caller built. `provides_labels` says
    /// whether it carries Loki's per-entry labels in the `labels` column, as
    /// `provides_labels` does for a Loki source.
    pub fn from_provider(
        name: impl Into<String>,
        table: Arc<dyn datafusion::catalog::TableProvider>,
        provides_labels: bool,
    ) -> Self {
        Self {
            name: name.into(),
            kind: Kind::Provider {
                table,
                provides_labels,
            },
        }
    }

    /// Resolves `source` to a catalog.
    ///
    /// `loki://` is Loki's own storage, through the index gateway at that
    /// address. Any other URI selects a Parquet dataset and its storage —
    /// `file://` locally, `s3://` and friends once their object stores are
    /// registered. Anything else is a path or glob of text logs, which keeps the
    /// bare-path case working as it always has.
    pub async fn open(source: &str, state: &SessionState) -> Result<Self> {
        match source.split_once("://") {
            Some(("loki", address)) => Self::loki(source, address).await,
            Some((scheme, _)) => Self::parquet(source, scheme, state).await,
            None => Ok(Self::files(source)),
        }
    }

    /// `loki://<gateway host:port>[?chunks=<url>][&tenant=<id>][&labels_since=<duration>]`.
    ///
    /// The tenant defaults to `fake`, which is what Loki uses when
    /// `auth_enabled` is off and what its own components send. Without `chunks`
    /// the catalog knows what exists but has nothing to read.
    async fn loki(source: &str, address: &str) -> Result<Self> {
        let (address, query) = match address.split_once('?') {
            Some((address, query)) => (address, query),
            None => (address, ""),
        };

        let mut tenant = DEFAULT_TENANT;
        let mut chunks = None;
        let mut labels_since = DEFAULT_LABELS_SINCE;
        // `split_once`, so a `chunks=file:///loki/chunks` value keeps its own
        // `=` and `/` characters.
        for parameter in query.split('&').filter(|parameter| !parameter.is_empty()) {
            match parameter.split_once('=') {
                Some(("tenant", value)) => tenant = value,
                Some(("chunks", value)) => chunks = Some(value),
                // A store whose newest data is older than a day — an archive, a
                // benchmark corpus — has no labels "recently", and a catalog
                // with no labels refuses every selector.
                Some(("labels_since", value)) => {
                    labels_since = parse_duration(value)
                        .and_then(|duration| chrono::TimeDelta::from_std(duration).ok())
                        .ok_or_else(|| {
                            DataFusionError::Plan(format!(
                                "{source:?}: labels_since {value:?} is not a duration"
                            ))
                        })?;
                }
                _ => {
                    return Err(DataFusionError::Plan(format!(
                        "{source:?}: unknown parameter {parameter:?}, \
                         expected chunks, tenant or labels_since"
                    )));
                }
            }
        }

        if address.is_empty() {
            return Err(DataFusionError::Plan(format!(
                "{source:?}: expected loki://<index gateway host:port>"
            )));
        }

        let gateway = IndexGateway::new(address, tenant)?;
        let table = match chunks {
            Some(chunks) => Some(Arc::new(
                LokiTable::open(gateway.clone(), ChunkStore::open(chunks)?, labels_since).await?,
            )),
            None => None,
        };

        Ok(Self {
            name: source.to_string(),
            kind: Kind::Loki { gateway, table },
        })
    }

    /// Whether this catalog puts labels in the `labels` column itself.
    ///
    /// Loki does: structured metadata is attached to an *entry*, so it arrives
    /// with the rows rather than being parsed out of a line or named by the
    /// schema. Anything that reads a label has to look there as well as in the
    /// line, and a series' identity has to include it.
    pub fn provides_labels(&self) -> bool {
        match &self.kind {
            Kind::Loki { .. } => true,
            Kind::Provider {
                provides_labels, ..
            } => *provides_labels,
            _ => false,
        }
    }

    /// The index service this catalog has, if it has one.
    ///
    /// A catalog whose labels are columns answers `/labels` from its schema; one
    /// backed by Loki asks the gateway, because the labels are the data's, not
    /// the table's.
    pub fn index(&self) -> Option<&IndexGateway> {
        match &self.kind {
            Kind::Loki { gateway, .. } => Some(gateway),
            _ => None,
        }
    }

    async fn parquet(source: &str, scheme: &str, state: &SessionState) -> Result<Self> {
        let url = ListingTableUrl::parse(source).map_err(|e| {
            DataFusionError::Plan(format!("{source:?} is not a usable {scheme} URL: {e}"))
        })?;

        let options = ListingOptions::new(Arc::new(ParquetFormat::default()))
            .with_file_extension(ParquetFormat::default().get_ext());
        let schema = options.infer_schema(state, &url).await?;

        let table = ListingTable::try_new(
            ListingTableConfig::new(url)
                .with_listing_options(options)
                .with_schema(schema),
        )?;

        Ok(Self {
            name: source.to_string(),
            kind: Kind::Parquet(Arc::new(table)),
        })
    }

    /// The bottom of every plan: a scan, plus whatever it takes to present the
    /// canonical columns.
    pub fn scan(&self) -> Result<LogicalPlanBuilder> {
        let reference = TableReference::bare(self.name.clone());

        match &self.kind {
            Kind::Files(table) => {
                let source = provider_as_source(Arc::clone(table) as Arc<_>);
                LogicalPlanBuilder::scan(reference, source, None)
            }
            Kind::Parquet(table) => {
                let mapping = parquet_mapping(table.schema().as_ref())?;
                let source = provider_as_source(Arc::clone(table) as Arc<_>);
                LogicalPlanBuilder::scan(reference, source, None)?.project(mapping)
            }
            Kind::Loki {
                table: Some(table), ..
            } => {
                let source = provider_as_source(Arc::clone(table) as Arc<_>);
                LogicalPlanBuilder::scan(reference, source, None)
            }
            Kind::Provider { table, .. } => {
                let source = provider_as_source(Arc::clone(table));
                LogicalPlanBuilder::scan(reference, source, None)
            }
            // Saying so beats answering a query with nothing, which is what an
            // empty scan would do.
            Kind::Loki { table: None, .. } => Err(DataFusionError::Plan(
                "this source has no chunks to read: add ?chunks=<url> to query its lines"
                    .to_string(),
            )),
        }
    }
}

/// Maps a Parquet schema onto the canonical columns.
///
/// A projection rather than a rewrite inside the provider: the optimizer already
/// pushes filters *through* a projection, rewriting the column references on the
/// way, so predicate and projection pushdown into Parquet still happen.
///
/// `timestamp` and `line` have to exist. Everything else becomes a label, which
/// is the convention until a catalogs file can say otherwise.
fn parquet_mapping(schema: &datafusion::arrow::datatypes::Schema) -> Result<Vec<DfExpr>> {
    for required in [TIMESTAMP, LINE] {
        if schema.field_with_name(required).is_err() {
            return Err(DataFusionError::Plan(format!(
                "a Parquet source needs a {required:?} column; this one has {}",
                schema
                    .fields()
                    .iter()
                    .map(|field| field.name().as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            )));
        }
    }

    // Cast rather than require an exact type: Parquet keeps timestamps in
    // whatever unit it was written with, and a `line` is as likely to be `Utf8`
    // as `Utf8View`. Casting here means the rest of the engine — including
    // `logfmt_parse`, which takes `Utf8View` — sees one shape, and no cast
    // appears in the middle of the plan.
    let mut mapping = vec![
        cast(
            col(TIMESTAMP),
            crate::table::log_schema().field(0).data_type().clone(),
        )
        .alias(TIMESTAMP),
        cast(col(LINE), DataType::Utf8View).alias(LINE),
    ];

    // Nothing has extracted labels yet, so the column starts empty — exactly as
    // it does for a text file before a parser stage.
    mapping.push(lit(ScalarValue::try_from(&labels_type())?).alias(LABELS));

    mapping.extend(
        schema
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .filter(|name| is_label(name))
            .map(col),
    );

    Ok(mapping)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A `loki://` source resolves to the gateway at that address, without
    /// dialling it: opening a catalog happens while planning, and a network
    /// round trip there would be a surprise.
    #[tokio::test]
    async fn a_loki_url_opens_an_index_gateway() {
        let ctx = datafusion::prelude::SessionContext::new();

        for source in [
            "loki://index-gateway:9008",
            "loki://index-gateway:9008?tenant=acme",
        ] {
            let catalog = Catalog::open(source, &ctx.state())
                .await
                .unwrap_or_else(|e| panic!("{source}: {e}"));
            assert!(catalog.index().is_some(), "{source} has an index");
        }
    }

    /// Reading the chunks is the next milestone, and a query says so rather than
    /// answering with nothing.
    #[tokio::test]
    async fn scanning_loki_is_not_implemented_yet() {
        let ctx = datafusion::prelude::SessionContext::new();
        let catalog = Catalog::open("loki://index-gateway:9008", &ctx.state())
            .await
            .expect("opens");

        let error = match catalog.scan() {
            Err(e) => e.to_string(),
            Ok(_) => panic!("there is nothing to scan yet"),
        };
        assert!(error.contains("chunks"), "got {error}");
    }

    /// A mistyped parameter is a mistake worth reporting: silently ignoring it
    /// would mean querying the wrong tenant.
    #[tokio::test]
    async fn an_unknown_loki_parameter_is_an_error() {
        let ctx = datafusion::prelude::SessionContext::new();
        let error = match Catalog::open("loki://gateway:9008?tennant=acme", &ctx.state()).await {
            Err(e) => e.to_string(),
            Ok(_) => panic!("an unknown parameter should be reported"),
        };
        assert!(error.contains("tennant"), "got {error}");
    }
}
