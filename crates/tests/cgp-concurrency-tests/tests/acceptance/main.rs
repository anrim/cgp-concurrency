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
mod http_logs;
#[path = "../../../../main/cgp-handler-extra/examples/match_handlers.rs"]
mod match_handlers;
#[path = "../../../../main/cgp-concurrency/examples/partition_articles.rs"]
mod partition_articles;
mod publish_revisions;
#[path = "../../../../main/cgp-graph/examples/revisions.rs"]
mod revisions;
#[path = "../../../../main/cgp-concurrency/examples/route_events.rs"]
mod route_events;
#[path = "../../../../main/cgp-concurrency/examples/route_files.rs"]
mod route_files;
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
fn a_failed_revision_survives_an_interrupted_read_and_the_open_feed_continues() {
    let run = core::pin::pin!(revisions::check_revisions());
    assert!(cgp_concurrency_tests::try_finish(run).is_ok());
}

#[test]
fn publish_revisions_delivers_every_revision_once_to_review_or_an_article_reader() {
    let (feed, input) = async_channel::bounded(1);
    let run = core::pin::pin!(publish_revisions::publish_revisions(feed, input));
    assert!(cgp_concurrency_tests::try_finish(run).is_ok());
}

#[test]
fn partition_articles_preserves_arrival_order_across_colliding_keys() {
    let run = core::pin::pin!(partition_articles::partition_articles());
    assert!(cgp_concurrency_tests::try_finish(run).is_ok());
}

#[test]
fn route_files_delivers_both_formats_then_resumes_after_rejection_on_the_open_feed() {
    // The scenario drives both sides. Waiting for any external wake is a stall.
    let run = core::pin::pin!(route_files::route_files());
    assert!(cgp_concurrency_tests::try_finish(run).is_ok());
}

#[test]
fn route_files_drains_both_readers_after_the_owner_finishes() {
    let run = core::pin::pin!(route_files::drain_files());
    assert!(cgp_concurrency_tests::try_finish(run).is_ok());
}

#[test]
fn route_files_cancels_a_blocked_send_and_restarts_at_the_next_unread_file() {
    let run = core::pin::pin!(route_files::cancel_files());
    assert!(cgp_concurrency_tests::try_finish(run).is_ok());
}

#[test]
fn route_events_stops_after_the_last_reader_of_the_same_revision_closes() {
    let revision = String::from("abc");
    let original = revision.as_ptr();
    let run = core::pin::pin!(route_events::route_events(revision));
    let Ok(published) = cgp_concurrency_tests::try_finish(run) else {
        panic!("routing stalled while the feed was open");
    };
    assert_eq!(published, "abc");
    assert_eq!(published.as_ptr(), original);
}

#[test]
fn a_closed_log_drains_while_its_peer_stays_live() {
    drain_feeds::main();
}
