//! Find borrows the reader. Its outcome is independent of the pending route.
use core::cell::Cell;
use core::num::NonZeroUsize;
use core::pin::pin;

use async_channel::{Receiver, bounded};
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency_tests::try_finish;
use cgp_handler::{HandlerRef, HandlerRefComponent};
use futures_util::StreamExt;

use super::{App, Inbox, Serve, TAG, ready};

#[cgp_impl(new Accept)]
impl HandlerRef<Serve, &'static str> for App {
    type Output = Inbox;

    async fn handle_ref(
        &self,
        _: PhantomData<Serve>,
        _: &&'static str,
    ) -> Result<Inbox, &'static str> {
        Ok(Inbox::Accepted)
    }
}

struct Search(Receiver<Result<bool, &'static str>>);

impl HasErrorType for Search {
    type Error = &'static str;
}

#[cgp_impl(new Decide)]
impl HandlerRef<Serve, &'static str> for Search {
    type Output = bool;

    async fn handle_ref(
        &self,
        _: PhantomData<Serve>,
        item: &&'static str,
    ) -> Result<bool, &'static str> {
        assert_eq!(*item, "A");
        self.0.recv().await.unwrap()
    }
}

fn check<D, E>(
    owner: stream::RouteOwner<impl Future<Output = RouteOutcome<&'static str, D, E>>>,
    reader: stream::RouteReceiver<&'static str>,
    reads: &Cell<usize>,
    decision: Result<bool, &'static str>,
    close: bool,
    destination: impl FnOnce(D),
) {
    let mut owner = pin!(owner);
    let mut wait = pin!(owner.as_mut().wait());
    let mut reader = pin!(reader);
    assert!(try_finish(wait.as_mut()).is_err());
    assert_eq!(reads.get(), 2);
    {
        let (resume, gate) = bounded(1);
        let app = Search(gate);
        let mut find = pin!(Find::<Decide>::find_stream(&app, TAG, reader.as_mut()));
        let predicate = try_finish(find.as_mut()).expect_err("predicate holds A");
        assert!(try_finish(wait.as_mut()).is_err());
        assert_eq!(reads.get(), 3, "B queued, C held");
        predicate.assert_triggered_by(|| resume.try_send(decision).unwrap());
        assert_eq!(ready(find), decision.map(|_| Some("A")));
    }
    let blocked = try_finish(wait.as_mut())
        .err()
        .expect("search must leave C blocked");
    assert_eq!(reads.get(), 3);
    if close {
        blocked.assert_triggered_by(|| reader.close());
        let Some(RouteOutcome::DestinationClosed {
            item: "C",
            destination: id,
        }) = ready(wait)
        else {
            panic!("expected C back")
        };
        destination(id);
        assert_eq!(reads.get(), 3, "D remains unread");
        assert_eq!(ready(reader.next()), Some("B"));
    } else {
        blocked.assert_triggered_by(|| assert_eq!(ready(reader.next()), Some("B")));
        assert!(try_finish(wait.as_mut()).is_err());
        assert_eq!(reads.get(), 4);
        assert_eq!(ready(reader.next()), Some("C"));
        assert!(matches!(ready(wait), Some(RouteOutcome::Exhausted)));
        assert_eq!(ready(reader.next()), Some("D"));
    }
    assert!(ready(reader.next()).is_none());
}

#[test]
fn a_match_or_error_leaves_the_lent_output_ready_to_resume_or_close_and_drain() {
    let mut app = App::new();
    app.layout.count = NonZeroUsize::MIN;
    for decision in [Ok(true), Err("search failed")] {
        for close in [false, true] {
            let reads = Cell::new(0);
            let input =
                || stream::iter(["A", "B", "C", "D"]).inspect(|_| reads.set(reads.get() + 1));
            let (owner, mut outputs) = Route::<Accept>::start(&app, TAG, input());
            let reader = outputs.take(Inbox::Accepted).unwrap();
            check(owner, reader, &reads, decision, close, |Inbox::Accepted| ());
            reads.set(0);
            type Indexed = Partition<(), ByKey<ReturnInput, StableHash>>;
            let (owner, mut outputs) = Indexed::start(&app, TAG, input());
            let reader = outputs.take(outputs.ids().next().unwrap()).unwrap();
            check(owner, reader, &reads, decision, close, |id| {
                assert_eq!(id.index(), 0)
            });
        }
    }
}
