include!("../../../../main/cgp-concurrency/examples/graph_checks.rs");

#[test]
fn singleton_matches_direct_approval() -> Result<(), String> {
    block_on(compare_singleton_approval())
}

#[test]
fn later_approval_arrives_while_first_request_waits() -> Result<(), String> {
    for passes_smoke in [true, false] {
        deliver_ready_approval(passes_smoke)?;
    }
    Ok(())
}

#[test]
fn scan_rejection_drains_smoke_and_allows_peer_approval() -> Result<(), String> {
    finish_peer_after_scan_rejection()
}

#[test]
fn resumed_read_drains_both_graphs_before_eof() -> Result<(), String> {
    drain_after_source_closure()
}

#[test]
fn cancelling_both_builds_drains_their_checks_without_approving_either() {
    cancel_pending_approvals();
}

#[test]
fn smoke_releases_its_receiver_while_scan_waits() -> Result<(), String> {
    let app = App::new(NonZeroUsize::MIN);
    let (request, policy, smoke) = request("demo");
    let mut check = pin!(GraphHandlers::<Checks>::handle(
        &app,
        PhantomData::<()>,
        request
    ));
    smoke.try_send(true).unwrap();
    assert!(drive(check.as_mut()).is_err());
    assert!(app.trace.borrow().contains(&"smoke passed"));
    assert!(smoke.is_closed());

    policy.try_send("demo:candidate".into()).unwrap();
    let Ok(approval) = drive(check) else {
        panic!("approval stalled after the policy arrived");
    };
    let Approved(image) = approval?;
    assert_eq!(image.name, "demo:candidate");
    Ok(())
}
