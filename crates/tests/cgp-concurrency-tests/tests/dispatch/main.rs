//! Bounded dispatch, filtering and executor placement through the facade.
extern crate cgp_core as cgp;

#[path = "../support/requests.rs"]
mod requests;
use requests::first_response;

mod bindings;
mod connection;
mod dag;
#[cfg(any(feature = "tokio", feature = "smol"))]
mod executor;
mod input_combinators;
mod routing;
mod stream_map;
mod workflows;
