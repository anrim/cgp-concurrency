use super::*;
use crate::graph_executors::graph_executors;
use crate::stream_map::ownership::mapped_graphs::{Intake, check_cancellation, check_owner_drop};

// Each executor runs the same named cases. Only the runtime setup and
// whether owner-drop cleanup can be observed synchronously differ.
macro_rules! behaviors {
    ($spawned:literal, $_worker:literal) => {
        #[test]
        fn singleton_matches_direct() {
            run(1, async |app| {
                singleton(feed(app), async |request| {
                    GraphHandlers::<Checks>::handle(app, PhantomData::<()>, request).await
                })
                .await;
            });
        }

        #[test]
        fn requests_choose_their_own_steps_and_outputs() {
            run(2, async |app| request_specific_steps(feed(app)).await);
        }

        #[test]
        fn ready_peer_on_open_feed() {
            for scan_passes in [true, false] {
                run(2, async |app| ready_peer(feed(app), scan_passes).await);
            }
        }

        #[test]
        fn independent_request_and_node_limits() {
            for (requests, nodes) in [(1, [2; 3]), (2, [2; 3]), (2, [1; 3]), (2, [1, 2, 1])] {
                run(requests, async |app| {
                    limits(feed(app), requests, nodes).await
                });
            }
        }

        #[test]
        fn error_drains_before_peer_success() {
            run(2, async |app| failed_peer(feed(app)).await);
        }

        #[test]
        fn resume_after_source_closure() {
            // A spare request slot lets the map observe EOF while A and B are gated.
            run(3, async |app| resume(feed(app)).await);
        }

        #[test]
        fn owner_drop_releases_both_graphs() {
            run(2, async |app| check_owner_drop(app, $spawned).await);
        }

        #[test]
        fn cancellation_drains_both_graphs() {
            run(2, async |app| {
                check_cancellation(app.clone(), Intake::Closed).await
            });
        }

        #[test]
        fn only_an_intake_cutoff_leaves_the_next_request_unread() {
            for intake in [Intake::FirstTwo, Intake::Open] {
                run(2, async |app| check_cancellation(app.clone(), intake).await);
            }
        }
    };
}

#[cfg(any(feature = "tokio", feature = "smol"))]
mod worker_handlers {
    use super::*;
    use crate::executor::App;

    type Worker<R> = App<Arc<R>>;

    impl_send_handler!([R: Send + Sync] (Worker<R>, (), Image) for Build);
    impl_send_handler!([R: Send + Sync, const INDEX: usize] (Worker<R>, (), Arc<Image>) for Check<INDEX>);
    impl_send_handler!([R: Send + Sync] (Worker<R>, (), Receipt) for Sign);
    impl_send_handler!([R: CanSpawnTask + Send + Sync + 'static] (Worker<R>, (), Request) for GraphHandlers<Checks>);
}

graph_executors!(behaviors);
