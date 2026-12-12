//! Caller-visible acceptance criteria for the stream-input release.
extern crate cgp_core as cgp;

#[path = "../../examples/http_logs/app.rs"]
mod app;
mod http_logs;
mod stream_inputs;
#[path = "../../examples/http_logs/workflow.rs"]
mod workflow;
