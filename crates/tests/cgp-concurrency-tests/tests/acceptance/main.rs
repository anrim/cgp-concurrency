//! Caller-visible acceptance scenarios.
extern crate cgp_core as cgp;

#[path = "../../examples/http_logs/app.rs"]
mod app;
#[path = "../../../../main/cgp-handler-extra/examples/borrowed.rs"]
mod borrowed;
#[path = "../../../../main/cgp-concurrency/examples/drain_feeds.rs"]
mod drain_feeds;
#[expect(
    dead_code,
    reason = "the acceptance suite calls the example scenarios individually"
)]
mod graph_checks;
mod http_logs;
mod stream_inputs;
#[path = "../../examples/http_logs/workflow.rs"]
mod workflow;

#[test]
fn borrowed_gateway_checks_leave_the_request_available_for_retry() {
    borrowed::main();
}

#[test]
fn a_closed_log_drains_while_its_peer_stays_live() {
    drain_feeds::main();
}
