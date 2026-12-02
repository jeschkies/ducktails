//! Scalar UDFs backing LogQL's pipeline stages.
//!
//! Three groups, by what they read: `logfmt` parses a line, `labels` reads the
//! list a parser stage wrote, and `compare` reads a label's text as a number.
//!
//! Each is a `ScalarUDF` rather than a plan node, so the optimizer keeps its
//! hands on everything around it — see `plan` for which shape it picks.

mod compare;
mod labels;
mod logfmt;

pub use compare::{Compare, Kind, label_compare};
pub use labels::{label_set, label_value, labels_fingerprint, labels_without};
pub use logfmt::{logfmt_field, logfmt_parse};
