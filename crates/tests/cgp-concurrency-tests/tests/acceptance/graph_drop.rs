use core::cell::{Cell, RefCell};
use core::future::pending;
use std::rc::Rc;

use async_channel::bounded;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;

use crate::fixture::try_finish;

#[derive(Debug)]
struct OnDrop(&'static str, Rc<RefCell<Vec<&'static str>>>);

impl Drop for OnDrop {
    fn drop(&mut self) {
        self.1.borrow_mut().push(self.0);
    }
}

struct App;

impl HasErrorType for App {
    type Error = OnDrop;
}

delegate_and_check_components! { App { GraphRunnerComponent: RunReadyNodes } }

#[cgp_impl(new AwaitResult)]
#[use_type(HasErrorType.Error)]
impl<T, F: Future<Output = Result<T, Error>>> Handler<(), F> {
    type Output = T;

    async fn handle(&self, _: PhantomData<()>, work: F) -> Result<T, Error> {
        work.await
    }
}

#[test]
fn dropping_an_unpolled_run_releases_inputs_without_starting_handlers() {
    let log = Rc::new(RefCell::new(Vec::new()));
    let started = Cell::new(false);
    let input = OnDrop("input", log.clone());
    let mut graph = HandlerGraph::new();
    graph.root::<AwaitResult, _>(async {
        started.set(true);
        Ok(input)
    });
    drop(graph.run(&App, 1, product![]));
    assert!(!started.get());
    assert_eq!(*log.borrow(), ["input"]);
}

#[test]
fn dropping_a_pending_run_releases_active_handlers_and_retained_values_once() {
    for during_drain in [false, true] {
        let log = Rc::new(RefCell::new(Vec::new()));
        let watch = |name| OnDrop(name, log.clone());
        let mut graph = HandlerGraph::new();
        let owned = graph.root::<AwaitResult, _>(async { Ok(watch("owned")) });
        let shared = graph.root::<ReturnInput, _>(watch("shared")).share();
        let copy = graph.then::<ReturnInput, _>(shared.clone());
        let (fail, gate) = bounded(1);
        graph.root::<AwaitResult, _>(async move { gate.recv().await.unwrap() });
        let queued = graph.root::<ReturnInput, _>(watch("queued"));
        for name in ["left", "right"] {
            let active = graph.root::<AwaitResult, _>(async move {
                let _guard = watch(name);
                pending::<Result<(), OnDrop>>().await
            });
            graph.order(copy.id(), active.id());
            graph.order(active.id(), queued.id());
        }

        let mut run = Box::pin(graph.run(&App, 3, product![owned, shared.clone(), copy]));
        let wake = try_finish(run.as_mut()).expect_err("active siblings are pending");
        assert!(log.borrow().is_empty());
        if during_drain {
            wake.assert_triggered_by(|| fail.try_send(Err::<(), _>(watch("error"))).unwrap());
            assert!(try_finish(run.as_mut()).is_err());
            log.borrow_mut().sort_unstable();
            assert_eq!(*log.borrow(), ["owned", "queued", "shared"]);
        }
        drop(run);
        assert!(fail.is_closed());
        log.borrow_mut().sort_unstable();
        let mut expected = vec!["left", "owned", "queued", "right", "shared"];
        if during_drain {
            expected.insert(0, "error");
        }
        assert_eq!(*log.borrow(), expected);
        drop(shared);
    }
}

#[cfg(any(feature = "tokio", feature = "smol"))]
mod blocking {
    use cgp::field::traits::HasField;
    use cgp_concurrency::runtime::BlockingLimit;
    use futures_lite::future;

    use super::*;
    use crate::blocking_support::slot_is_occupied;

    async fn check_slot<P>(pool: P)
    where
        P: CanUnblock + HasField<Symbol!("blocking_limit"), Value = BlockingLimit>,
    {
        let limit = pool.get_field(PhantomData::<Symbol!("blocking_limit")>);
        let (entered, started) = bounded(1);
        let (release, gate) = bounded::<()>(1);
        let (on_exit, exited) = bounded(1);
        let mut graph = HandlerGraph::new();
        graph.root::<AwaitResult, _>(async {
            let task = pool.unblock(move || {
                entered.try_send(()).unwrap();
                let _ = gate.recv_blocking();
                on_exit.try_send(()).unwrap();
            });
            task.await.into_result().unwrap();
            Ok(())
        });

        let mut run = Box::pin(graph.run(&App, 1, product![]));
        assert!(future::poll_once(&mut run).await.is_none());
        started.recv().await.unwrap();
        drop(run);
        assert!(slot_is_occupied(limit).await);

        let next = pool.unblock(move || exited.try_recv());
        release.try_send(()).unwrap();
        assert_eq!(next.await, TaskOutcome::Completed(Ok(())));
        assert!(!slot_is_occupied(limit).await);
    }

    #[cfg(feature = "tokio")]
    #[test]
    fn tokio_running_closure_keeps_its_slot_on_graph_drop() {
        let executor = cgp_concurrency::tokio::Executor::new()
            .unwrap()
            .with_blocking(1)
            .unwrap();
        executor.block_on(check_slot(executor.blocking_pool()));
    }

    #[cfg(feature = "smol")]
    #[test]
    fn smol_running_closure_keeps_its_slot_on_graph_drop() {
        let executor = cgp_concurrency::smol::Executor::new()
            .with_blocking(1)
            .unwrap();
        executor.block_on(check_slot(executor.blocking_pool()));
    }
}
