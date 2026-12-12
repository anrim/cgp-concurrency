//! Registration, scheduling and cleanup of caller-owned graph runs.
extern crate cgp_core as cgp;

#[path = "../support/requests.rs"]
mod requests;
use requests::first_response;

#[cfg(any(feature = "tokio", feature = "smol"))]
#[path = "../support/blocking.rs"]
mod blocking_support;
mod graph;
mod graph_drop;
mod graph_stage;
mod hypershell;
