//! Saturate one boundary at a time, then return one slot to the router.
use core::cell::Cell;
use core::num::NonZeroUsize;
use core::pin::pin;

use async_channel::{Receiver, bounded};
use cgp::core::field::traits::FieldGetter;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream::{Inherit, StreamLifecycleComponent};
use cgp_concurrency_tests::try_finish;
use cgp_handler::{HandlerRef, HandlerRefComponent, PipeHandlers};
use futures_util::StreamExt;

use super::{Inbox, Serve, TAG, ready};

#[derive(HasField)]
struct App {
    limits: [NonZeroUsize; 3],
    lookups: [Cell<usize>; 3],
    map_limit: NonZeroUsize,
    start: Receiver<()>,
    resume: Receiver<()>,
    starts: Cell<usize>,
    completed: Cell<usize>,
    consumed: Cell<usize>,
    selected: Cell<usize>,
}

impl HasErrorType for App {
    type Error = ();
}
delegate_components! { App { AsyncExecutorComponent: InlineExecution } }

struct Limit<const I: usize>;
impl<const I: usize, Stage> FieldGetter<App, Stage> for Limit<I> {
    type Value = NonZeroUsize;

    fn get_field(app: &App, _: PhantomData<Stage>) -> &NonZeroUsize {
        let count = &app.lookups[I];
        count.set(count.get() + 1);
        &app.limits[I]
    }
}

type Row = Result<usize, ()>;

delegate_components! { Load { StreamLifecycleComponent: Inherit } }

#[cgp_impl(new Load)]
impl Handler<Serve, usize> for App {
    type Output = usize;

    async fn handle(&self, _: PhantomData<Serve>, id: usize) -> Row {
        self.starts.set(self.starts.get() + 1);
        let _ = self.start.recv().await;
        self.completed.set(self.completed.get() + 1);
        Ok(id)
    }
}

delegate_components! { Consume { StreamLifecycleComponent: Inherit } }

#[cgp_impl(new Consume)]
impl Handler<Serve, Row> for App {
    type Output = usize;

    async fn handle(&self, _: PhantomData<Serve>, row: Row) -> Row {
        self.consumed.set(self.consumed.get() + 1);
        let _ = self.resume.recv().await;
        row
    }
}

#[cgp_impl(new Select)]
impl HandlerRef<Serve, Row> for App {
    type Output = Inbox;

    async fn handle_ref(&self, _: PhantomData<Serve>, _: &Row) -> Result<Inbox, ()> {
        self.selected.set(self.selected.get() + 1);
        Ok(Inbox::Accepted)
    }
}

type Records = Queue<Map<Load, Limit<0>>, Map<Consume>, Limit<1>>;
type Pipeline = PipeHandlers<Product![Records, Route<Select, Limit<2>>]>;

#[test]
fn map_admission_queue_buffer_and_route_slots_are_independent() {
    for limits @ [map, queue, route] in [[3, 2, 1], [2, 3, 1], [2, 3, 2], [2, 1, 2]] {
        let (start, load) = bounded(1);
        let (resume, consume) = bounded(1);
        let app = App {
            limits: limits.map(|n| NonZeroUsize::new(n).unwrap()),
            lookups: Default::default(),
            map_limit: NonZeroUsize::MIN, // one consumer, independent of the producer
            start: load,
            resume: consume,
            starts: Cell::new(0),
            completed: Cell::new(0),
            consumed: Cell::new(0),
            selected: Cell::new(0),
        };
        let reads = Cell::new(0);
        let input = stream::iter(0..16).inspect(|_| reads.set(reads.get() + 1));
        let (owner, mut outputs) = Pipeline::start(&app, TAG, input);
        let mut reader = pin!(outputs.take(Inbox::Accepted).unwrap());
        let mut owner = pin!(owner);
        let mut wait = pin!(owner.as_mut().wait());
        let lookups = || app.lookups.each_ref().map(Cell::get);
        assert_eq!(lookups(), [1; 3]);
        assert_eq!(reads.get(), 0);

        let pending = try_finish(wait.as_mut()).expect_err("stage must be blocked");
        assert_eq!((reads.get(), app.starts.get()), (map, map));
        pending.assert_triggered_by(|| drop(start));
        let pending = try_finish(wait.as_mut()).expect_err("stage must be blocked");
        // One in the consumer, one blocked send, the rest in the queue.
        assert_eq!(app.consumed.get(), 1);
        assert_eq!(app.completed.get(), queue + 2);
        assert_eq!(app.selected.get(), 0);
        pending.assert_triggered_by(|| drop(resume));
        let blocked = try_finish(wait.as_mut()).expect_err("stage must be blocked");
        assert_eq!(app.selected.get(), route + 1);
        let mut received = Vec::new();
        blocked.assert_triggered_by(|| received.push(ready(reader.next()).unwrap().unwrap()));
        assert!(try_finish(wait.as_mut()).is_err());
        assert_eq!(app.selected.get(), route + 2);
        let drain = async {
            while let Some(row) = reader.next().await {
                received.push(row.unwrap());
            }
        };
        let both = futures_lite::future::zip(wait, drain);
        assert!(matches!(
            try_finish(pin!(both)),
            Ok((Some(RouteOutcome::Exhausted), ()))
        ));
        received.sort_unstable();
        assert_eq!(received, (0..16).collect::<Vec<_>>());
        assert_eq!(lookups(), [1; 3]);
    }
}
