extern crate cgp_core as cgp;

use std::future::poll_fn;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Mutex;
use std::task::Poll;

use cgp::prelude::*;
use cgp_handler::{Handler, HandlerComponent, HandlerRef, HandlerRefComponent};
use cgp_handler_extra::BranchHandlers;
use cgp_handler_extra::stream::{Stream, once};
use futures_lite::StreamExt;
use futures_lite::future::{block_on, yield_now};

use self::Event::{Check, Dropped, Left, Right};

struct App;

impl HasErrorType for App {
    type Error = &'static str;
}

type Dispatch = Rc<()>;
type Route = BranchHandlers<Decide, Branch<true>, Branch<false>>;

#[derive(Debug, PartialEq, Eq)]
enum Event {
    Check,
    Left,
    Right,
    Dropped,
}

struct Input<'a> {
    events: &'a Mutex<Vec<Event>>,
    decision: Result<bool, &'static str>,
    outcome: Result<&'a str, &'static str>,
}

impl<'a> Input<'a> {
    fn record(&self, event: Event) {
        self.events.lock().unwrap().push(event);
    }

    // Take self so the pending branch owns the entire input across the await.
    async fn finish(self) -> Result<&'a str, &'static str> {
        yield_now().await;
        self.outcome
    }
}

impl Drop for Input<'_> {
    fn drop(&mut self) {
        self.record(Dropped);
    }
}

// Record dispatch before returning each future so even discarded calls are visible.
#[cgp_impl(new Decide)]
impl HandlerRef<Dispatch, Input<'_>> for App {
    type Output = bool;

    fn handle_ref(
        &self,
        _: PhantomData<Dispatch>,
        input: &Input<'_>,
    ) -> impl Future<Output = Result<bool, &'static str>> {
        input.record(Check);
        async move {
            yield_now().await;
            input.decision
        }
    }
}

struct Branch<const LEFT: bool>;

#[cgp_impl(Branch<LEFT>)]
impl<'a, const LEFT: bool> Handler<Dispatch, Input<'a>> for App {
    type Output = &'a str;

    fn handle(
        &self,
        _: PhantomData<Dispatch>,
        input: Input<'a>,
    ) -> impl Future<Output = Result<&'a str, &'static str>> {
        input.record(if LEFT { Left } else { Right });
        input.finish()
    }
}

// Moving the stream also moves its pending handler future, even with an Rc tag.
fn route<'a>(
    events: &'a Mutex<Vec<Event>>,
    decision: Result<bool, &'static str>,
    outcome: Result<&'a str, &'static str>,
) -> impl Stream<Item = Result<&'a str, &'static str>> + Send + 'a {
    let input = Input {
        events,
        decision,
        outcome,
    };
    once(input).then(|input| Route::handle(&App, PhantomData::<Dispatch>, input))
}

#[test]
fn each_decision_moves_the_input_to_exactly_one_branch() {
    let value = String::from("borrowed output");
    for (decision, selected) in [(true, Left), (false, Right)] {
        let events = Mutex::default();
        let result = block_on(pin!(route(&events, Ok(decision), Ok(&value))).next());
        assert_eq!(result, Some(Ok(value.as_str())));
        assert_eq!(events.into_inner().unwrap(), [Check, selected, Dropped]);
    }
}

#[test]
fn predicate_error_skips_both_branches() {
    let events = Mutex::default();
    let result = block_on(pin!(route(&events, Err("predicate failed"), Ok("unused"))).next());
    assert_eq!(result, Some(Err("predicate failed")));
    assert_eq!(events.into_inner().unwrap(), [Check, Dropped]);
}

#[test]
fn either_branch_can_fail_without_falling_back() {
    for (decision, selected) in [(true, Left), (false, Right)] {
        let events = Mutex::default();
        let result = block_on(pin!(route(&events, Ok(decision), Err("branch failed"))).next());
        assert_eq!(result, Some(Err("branch failed")));
        assert_eq!(events.into_inner().unwrap(), [Check, selected, Dropped]);
    }
}

// Stop when the requested handler is pending, regardless of how many polls it took.
fn cancel_during(stage: Event) -> Vec<Event> {
    let events = Mutex::default();
    {
        let mut call = pin!(route(&events, Ok(false), Ok("unused")));
        block_on(poll_fn(|cx| {
            assert!(call.as_mut().poll_next(cx).is_pending());
            if events.lock().unwrap().last() == Some(&stage) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        }));
    }
    events.into_inner().unwrap()
}

#[test]
fn dropping_during_the_predicate_releases_the_input_without_dispatch() {
    assert_eq!(cancel_during(Check), [Check, Dropped]);
}

#[test]
fn dropping_during_the_selected_branch_releases_its_input() {
    assert_eq!(cancel_during(Right), [Check, Right, Dropped]);
}
