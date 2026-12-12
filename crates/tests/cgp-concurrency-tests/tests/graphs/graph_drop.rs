use core::cell::{Cell, RefCell};
use core::future::pending;
use core::pin::Pin;
use std::rc::Rc;

use async_channel::bounded;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency_tests::try_finish;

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

delegate_and_check_components! { App { AsyncExecutorComponent: InlineExecution, HandlerGraphRunnerComponent: RunDependencyGraph } }

#[cgp_impl(new AwaitResult)]
#[use_type(HasErrorType.Error)]
impl<T, F: Future<Output = Result<T, Error>>> Handler<(), F> {
    type Output = T;

    async fn handle(&self, _: PhantomData<()>, work: F) -> Result<T, Error> {
        work.await
    }
}

#[test]
fn cancellation_during_a_wrapped_runners_cleanup_preserves_the_handler_error() {
    struct ParkAfterDrain(Cell<bool>);

    impl HasErrorType for ParkAfterDrain {
        type Error = OnDrop;
    }

    impl HasAsyncExecutor for ParkAfterDrain {
        type Executor = InlineExecution;
    }
    impl CanRunHandlerGraph for ParkAfterDrain {
        type Scope = ();

        async fn run_validated_graph(
            &self,
            graph: &mut ValidatedGraph<'_, OnDrop>,
        ) -> Result<(), OnDrop> {
            RunDependencyGraph::run_validated_graph(self, graph).await?;
            assert_eq!(graph.handler_error().unwrap().0, "first");
            self.0.set(true);
            pending().await
        }
    }

    let app = ParkAfterDrain(Cell::new(false));
    let log = Rc::new(RefCell::new(Vec::new()));
    let (release, gate) = bounded::<()>(1);
    let mut graph = HandlerGraph::new();
    let token = graph.cancellation_token();
    graph.root::<AwaitResult, _>(core::future::ready(Err::<(), _>(OnDrop(
        "first",
        log.clone(),
    ))));
    graph.root::<AwaitResult, _>(async move {
        gate.recv().await.unwrap();
        token.request_cancel();
        Ok(())
    });

    let mut run = graph.run(&app, 2, product![]);
    let wake =
        try_finish(Pin::new(&mut run)).expect_err("the failed handler has a pending sibling");
    wake.assert_triggered_by(|| release.try_send(()).unwrap());
    let Ok(Err(GraphRunError::Handler(error))) = try_finish(Pin::new(&mut run)) else {
        panic!("the caller must receive the first handler error");
    };
    assert!(app.0.get(), "the wrapping provider parked after the drain");
    assert_eq!(error.0, "first");
    assert!(log.borrow().is_empty());
    drop(error);
    assert_eq!(*log.borrow(), ["first"]);
}

#[test]
fn facade_finishes_an_error_drain_after_the_provider_returns() {
    struct InterruptDrain;

    impl HasErrorType for InterruptDrain {
        type Error = &'static str;
    }

    impl HasAsyncExecutor for InterruptDrain {
        type Executor = InlineExecution;
    }
    impl CanRunHandlerGraph for InterruptDrain {
        type Scope = ();

        async fn run_validated_graph(
            &self,
            graph: &mut ValidatedGraph<'_, &'static str>,
        ) -> Result<(), &'static str> {
            let scheduling = RunDependencyGraph::run_validated_graph(self, graph);
            assert!(futures_lite::future::poll_once(scheduling).await.is_none());
            assert_eq!(graph.handler_error(), Some(&"first"));
            Err("provider")
        }
    }

    let (release, gate) = bounded::<()>(1);
    let finished = Cell::new(false);
    let mut graph = HandlerGraph::new();
    graph.root::<AwaitResult, _>(core::future::ready(Err::<(), _>("first")));
    graph.root::<AwaitResult, _>(async {
        gate.recv().await.unwrap();
        finished.set(true);
        Err::<(), _>("sibling")
    });
    let mut run = graph.run(&InterruptDrain, 2, product![]);
    let wake =
        try_finish(Pin::new(&mut run)).expect_err("an admitted sibling still needs to finish");
    wake.assert_triggered_by(|| release.try_send(()).unwrap());
    assert!(matches!(
        try_finish(Pin::new(&mut run)),
        Ok(Err(GraphRunError::Handler("first")))
    ));
    assert!(finished.get());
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
        let mut graph = HandlerGraph::<App>::new();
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

        let request = cgp_concurrency::stream::once((graph, product![owned, shared.clone(), copy]));
        let mut run = Box::pin(crate::first_response(request, |(graph, outputs)| {
            graph.run(&App, 3, outputs)
        }));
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

#[test]
fn cancel_signals_handlers_then_waits_for_cleanup_without_starting_dependents() {
    let (sender, receiver) = bounded::<()>(1);
    let (finish, gate) = bounded::<()>(1);
    let cleaning = Cell::new(false);
    let skipped = Cell::new(false);
    let mut graph = HandlerGraph::<App>::new();
    let stop = graph.cancellation_token();
    let worker_stop = stop.clone();
    let cleaning_started = &cleaning;
    let requested = graph.root::<ReturnInput, _>(sender.clone());
    let active = graph.root::<AwaitResult, _>(async move {
        worker_stop.cancelled().await;
        assert!(receiver.recv().await.is_err(), "graph still holds a sender");
        cleaning_started.set(true);
        gate.recv().await.unwrap();
        Ok(())
    });
    let next = graph.root::<AwaitResult, _>(async {
        skipped.set(true);
        Ok(sender)
    });
    graph.order(active.id(), next.id());

    let mut run = graph.run(&App, 2, requested);
    let wake = try_finish(Pin::new(&mut run)).expect_err("active handler awaits cancellation");
    wake.assert_triggered_by(|| {
        let _wait = run.cancel();
    });
    assert!(stop.is_cancelled());
    let wake = try_finish(Pin::new(run.cancel())).expect_err("cleanup is still gated");
    assert!(cleaning.get());
    wake.assert_triggered_by(|| finish.try_send(()).unwrap());
    assert!(matches!(
        try_finish(Pin::new(&mut run)),
        Ok(Err(GraphRunError::Cancelled))
    ));
    assert!(!skipped.get());
}

#[test]
fn a_handler_can_cancel_without_refilling_in_the_same_poll() {
    let skipped = Cell::new(false);
    let mut graph = HandlerGraph::new();
    let stop = graph.cancellation_token();
    graph.root::<AwaitResult, _>(async move {
        stop.request_cancel();
        Ok(())
    });
    graph.root::<AwaitResult, _>(async {
        skipped.set(true);
        Ok(())
    });
    let result = futures_lite::future::block_on(graph.run(&App, 1, product![]));
    assert!(matches!(result, Err(GraphRunError::Cancelled)));
    assert!(!skipped.get());
}

#[cfg(any(feature = "tokio", feature = "smol"))]
mod blocking {
    use cgp::field::traits::HasField;
    use cgp_concurrency::runtime::BlockingLimit;
    use futures_lite::future;

    use super::*;
    use crate::blocking_support::slot_is_occupied;

    async fn check_slot<P>(pool: P, cancel: bool)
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

        let mut run = graph.run(&App, 1, product![]);
        assert!(future::poll_once(&mut run).await.is_none());
        started.recv().await.unwrap();
        let drain = if cancel {
            assert!(future::poll_once(run.cancel()).await.is_none());
            Some(run)
        } else {
            drop(run);
            None
        };
        assert!(slot_is_occupied(limit).await);

        let next = pool.unblock(move || exited.try_recv());
        release.try_send(()).unwrap();
        if let Some(run) = drain {
            assert!(matches!(run.await, Err(GraphRunError::Cancelled)));
        }
        assert_eq!(next.await, TaskOutcome::Completed(Ok(())));
        assert!(!slot_is_occupied(limit).await);
    }

    #[cfg(feature = "tokio")]
    #[test]
    fn tokio_running_closure_keeps_its_slot_on_graph_drop_or_cancel() {
        let executor = cgp_concurrency::tokio::Executor::new()
            .unwrap()
            .with_blocking(1)
            .unwrap();
        for cancel in [false, true] {
            executor.block_on(check_slot(executor.blocking_pool(), cancel));
        }
    }

    #[cfg(feature = "smol")]
    #[test]
    fn smol_running_closure_keeps_its_slot_on_graph_drop_or_cancel() {
        let executor = cgp_concurrency::smol::Executor::new()
            .with_blocking(1)
            .unwrap();
        for cancel in [false, true] {
            executor.block_on(check_slot(executor.blocking_pool(), cancel));
        }
    }
}
