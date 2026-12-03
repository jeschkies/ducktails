//! The generated clients for the Loki protocols ducktails speaks.
//!
//! One parent module, because a cross-package reference in a protocol — the
//! scheduler handing over an `httpgrpc.HTTPRequest` — is generated as
//! `super::httpgrpc`, so the packages have to be siblings.
//!
//! The `.proto` files in `proto/` are hand-written subsets of Loki's own: field
//! numbers match, which is all the wire cares about, and what they leave out is
//! what ducktails does not answer. See each file for what and why.

#![allow(clippy::doc_overindented_list_items)]

pub mod httpgrpc {
    tonic::include_proto!("httpgrpc");
}

pub mod schedulerpb {
    tonic::include_proto!("schedulerpb");
}

pub mod frontendv2pb {
    tonic::include_proto!("frontendv2pb");
}

pub mod indexgatewaypb {
    tonic::include_proto!("indexgatewaypb");
}
