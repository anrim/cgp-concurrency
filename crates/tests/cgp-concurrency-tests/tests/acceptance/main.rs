//! Caller-visible stream acceptance scenarios.
extern crate cgp_core as cgp;

#[path = "../../examples/http_logs/app.rs"]
mod app;
#[expect(
    dead_code,
    reason = "the acceptance suite calls the example scenarios individually"
)]
mod graph_checks;
mod http_logs;
mod stream_inputs;
#[path = "../../examples/http_logs/workflow.rs"]
mod workflow;
