use core::pin::pin;
use core::task::Context;

use async_channel::{Receiver, RecvError};
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream::{self, AttachStream, Stream};
use cgp_concurrency_tests::{try_finish, wake_channel};
use cgp_handler::{Computer, PromoteRef};
use futures_lite::StreamExt;
use futures_lite::future::block_on;

use super::App;

struct Check;
#[derive(Debug)]
struct Ticket<'a> {
    title: &'a str,
    decision: async_channel::Receiver<bool>,
}

delegate_components! { Accepted { stream::StreamLifecycleComponent: stream::Inherit } }

#[cgp_impl(new Accepted)]
impl<'a> Handler<Check, &Ticket<'a>>
where
    Self: CanRaiseError<RecvError>,
{
    type Output = bool;
    async fn handle(
        &self,
        _: PhantomData<Check>,
        ticket: &Ticket<'a>,
    ) -> Result<bool, Self::Error> {
        ticket.decision.recv().await.map_err(Self::raise_error)
    }
}

type Matches = Filter<PromoteRef<Accepted>>;

impl CanRaiseError<RecvError> for App {
    fn raise_error(error: RecvError) -> RecvError {
        error
    }
}

async fn check_live_selection<'a, Ctx>(app: &Ctx, title: &'a str, expected_error: Ctx::Error)
where
    Ctx: HasErrorType<Error: core::fmt::Debug + Eq>,
    for<'ctx> Matches: Computer<
            &'ctx Ctx,
            Check,
            (),
            Output: AttachStream<Receiver<Ticket<'a>>, Item = Result<Ticket<'a>, Ctx::Error>>,
        >,
{
    let (feed, tickets) = async_channel::unbounded();
    let submit = |name| {
        let (vote, decision) = async_channel::bounded(1);
        feed.try_send(Ticket {
            title: name,
            decision,
        })
        .unwrap();
        vote
    };
    let pending = submit("held");
    let draft = submit("draft");
    let accepted = submit(title);
    let invalid = submit("invalid");
    let mut output = pin!(Matches::stream(app, PhantomData::<Check>, tickets.clone()));
    let mut read = pin!(output.next());
    try_finish(read.as_mut()).expect_err("the first two predicates are gated");
    assert_eq!(tickets.len(), 2);

    draft.try_send(false).unwrap();
    accepted.try_send(true).unwrap();
    let first = read.await.unwrap().unwrap();
    assert!(core::ptr::eq(first.title, title));
    drop(invalid);
    assert_eq!(output.next().await.unwrap().err(), Some(expected_error));
    pending.try_send(true).unwrap();
    assert_eq!(output.next().await.unwrap().unwrap().title, "held");
    drop(feed);
    assert!(output.next().await.is_none());
}

#[test]
fn a_skip_frees_a_slot_and_later_matches_and_errors_overtake_a_pending_predicate() {
    let title = String::from("approved");
    block_on(check_live_selection(&App::new(2), &title, RecvError));
}

#[cfg(any(feature = "tokio", feature = "smol"))]
mod runtime {
    use std::sync::Arc;

    use super::*;
    use crate::executor::App;

    impl<R> CanRaiseError<RecvError> for App<R> {
        fn raise_error(error: RecvError) -> String {
            error.to_string()
        }
    }

    impl_send_handler!([R: Send + Sync] (App<Arc<R>>, Check, Ticket<'static>) for Keep<PromoteRef<Accepted>>);

    macro_rules! cases {
        ($_spawned:literal, $_worker:literal) => {
            #[test]
            fn a_skip_frees_a_slot_and_later_matches_and_errors_overtake_a_pending_predicate() {
                run(2, async |app| {
                    check_live_selection(app, "approved", RecvError.to_string()).await
                });
            }
        };
    }

    crate::bindings::spawned_executors!(cases);
}

delegate_components! { SelectLast { stream::StreamLifecycleComponent: stream::Inherit } }

#[cgp_impl(new SelectLast)]
impl Handler<Check, usize> for App {
    type Output = Option<usize>;
    async fn handle(
        &self,
        _: PhantomData<Check>,
        index: usize,
    ) -> Result<Self::Output, async_channel::RecvError> {
        Ok((index == LAST).then_some(index))
    }
}

const LAST: usize = 16_384;

#[test]
fn long_skip_runs_wake_resume_and_leave_unread_input_on_drop() {
    let app = App::new(1);
    for cancel in [false, true] {
        let reads = core::cell::Cell::new(0);
        let mut items = stream::iter(0..=LAST).inspect(|_| reads.set(reads.get() + 1));
        {
            let mut output = pin!(FilterMap::<SelectLast>::stream(
                &app,
                PhantomData::<Check>,
                &mut items
            ));
            let (waker, wakes) = wake_channel();
            assert!(
                output
                    .as_mut()
                    .poll_next(&mut Context::from_waker(&waker))
                    .is_pending()
            );
            wakes.try_recv().expect("skip run must wake its caller");
            assert!((1..LAST).contains(&reads.get()));
            if !cancel {
                assert_eq!(block_on(output.next()), Some(Ok(LAST)));
                assert_eq!(block_on(output.next()), None);
            }
        }
        if cancel {
            let next = reads.get();
            assert_eq!(block_on(items.next()), Some(next));
        }
    }
}
