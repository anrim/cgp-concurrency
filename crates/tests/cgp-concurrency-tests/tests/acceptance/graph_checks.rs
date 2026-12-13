include!("../../../../main/cgp-concurrency/examples/graph_checks.rs");

#[test]
fn singleton_matches_direct_approval() -> Result<(), String> {
    block_on(compare_singleton_approval())
}

#[test]
fn later_approval_arrives_while_first_request_waits() -> Result<(), String> {
    deliver_ready_approval()
}
