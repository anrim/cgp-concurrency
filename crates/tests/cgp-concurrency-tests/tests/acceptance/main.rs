//! Caller-visible acceptance scenarios.
extern crate cgp_core as cgp;

#[path = "../../examples/http_logs/app.rs"]
mod app;
#[path = "../../../../main/cgp-handler-extra/examples/borrowed.rs"]
mod borrowed;
#[path = "../../../../main/cgp-concurrency/examples/drain_feeds.rs"]
mod drain_feeds;
#[path = "../../examples/eligible.rs"]
mod eligible;
#[expect(
    dead_code,
    reason = "the acceptance suite calls the example scenarios individually"
)]
mod graph_checks;
mod http_logs;
#[path = "../../../../main/cgp-handler-extra/examples/match_handlers.rs"]
mod match_handlers;
mod stream_inputs;
#[path = "../../examples/http_logs/workflow.rs"]
mod workflow;

#[test]
fn borrowed_gateway_checks_leave_the_request_available_for_retry() {
    borrowed::main();
}

#[test]
fn match_handlers_agree_with_native_rollout_and_allow_retry() {
    match_handlers::main();
}

#[test]
fn match_handlers_share_one_policy_between_keep_and_branch() {
    eligible::main();
}

#[test]
fn a_closed_log_drains_while_its_peer_stays_live() {
    drain_feeds::main();
}
