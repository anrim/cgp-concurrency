//! Bounded dispatch, filtering and executor placement through the facade.
extern crate cgp_core as cgp;

#[path = "../support/requests.rs"]
mod requests;
use requests::first_response;

mod connection;
#[cfg(any(feature = "tokio", feature = "smol"))]
mod executor;
mod graph_executors;
mod graph_runs;
mod input_combinators;
mod mapped_graphs;
mod routing;
mod stream_map;
mod workflows;
