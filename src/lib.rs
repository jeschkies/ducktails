//! LogQL over Apache DataFusion. Like DuckDB but for logs.
//!
//! The library is everything except argv, stdout and exit codes — those live in
//! `main.rs`.

pub mod catalog;
pub mod chunk;
pub mod chunk_exec;
pub mod chunk_store;
pub mod error;
pub mod export;
pub mod index_gateway;
pub mod loki_table;
pub mod output;
pub mod parser;
pub mod plan;
pub mod proto;
pub mod querier;
pub mod query;
pub mod scanner;
pub mod server;
pub mod table;
pub mod udf;
pub mod units;
