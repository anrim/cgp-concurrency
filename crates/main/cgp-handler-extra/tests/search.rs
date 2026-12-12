extern crate cgp_core as cgp;

use core::pin::pin;
use std::rc::Rc;

use cgp::prelude::*;
use cgp_handler::{Handler, HandlerRef, HandlerRefComponent};
use cgp_handler_extra::stream::{self, Stream};
use cgp_handler_extra::{All, Any, Find};
use futures_lite::StreamExt;
use futures_lite::future::{block_on, poll_once, yield_now};

struct App;

impl HasErrorType for App {
    type Error = &'static str;
}

// Only this tag selects the predicate. The marker stays out of its future.
type Check = Rc<()>;
const TAG: PhantomData<Check> = PhantomData;

#[derive(Debug, PartialEq, Eq)]
enum Item {
    Match(&'static str),
    Skip,
    Invalid,
}

use Item::*;

#[cgp_impl(new Matches)]
impl HandlerRef<Check, Item> for App {
    type Output = bool;

    #[expect(
        clippy::manual_async_fn,
        reason = "Only dispatch needs the non-Send tag"
    )]
    fn handle_ref(
        &self,
        _: PhantomData<Check>,
        item: &Item,
    ) -> impl Future<Output = Result<bool, &'static str>> {
        async move {
            yield_now().await;
            match item {
                Match(_) => Ok(true),
                Skip => Ok(false),
                Invalid => Err("invalid item"),
            }
        }
    }
}

// All three futures can move when the tag alone is non-Send.
fn run<S: Stream, F: Future + Send>(queries: S, search: impl FnMut(S::Item) -> F) -> F::Output {
    block_on(pin!(queries.then(search)).next()).expect("one query")
}

#[test]
fn empty_searches_return_their_exhaustion_answers() {
    assert_eq!(
        run(stream::once([]), |items| Find::<Matches>::handle(
            &App, TAG, items
        )),
        Ok(None)
    );
    assert_eq!(
        run(stream::once([]), |items| Any::<Matches>::handle(
            &App, TAG, items
        )),
        Ok(false)
    );
    assert_eq!(
        run(stream::once([]), |items| All::<Matches>::handle(
            &App, TAG, items
        )),
        Ok(true)
    );
}

#[test]
fn search_finishes_one_predicate_per_item_before_the_next_read() {
    use core::cell::RefCell;

    #[derive(Debug, PartialEq, Eq)]
    enum Event {
        Read(u8),
        Called(u8),
        Finished(u8),
    }
    use Event::*;

    struct Trace(RefCell<Vec<Event>>);

    impl HasErrorType for Trace {
        type Error = ();
    }

    #[cgp_impl(new IsTwo)]
    impl HandlerRef<Check, u8> for Trace {
        type Output = bool;

        fn handle_ref(
            &self,
            _: PhantomData<Check>,
            item: &u8,
        ) -> impl Future<Output = Result<bool, ()>> {
            self.0.borrow_mut().push(Called(*item));
            async move {
                yield_now().await;
                self.0.borrow_mut().push(Finished(*item));
                Ok(*item == 2)
            }
        }
    }

    let trace = Trace(RefCell::default());
    let items = (1..=3).inspect(|&item| trace.0.borrow_mut().push(Read(item)));
    let search = stream::once(items).then(|input| Find::<IsTwo>::handle(&trace, TAG, input));
    assert!(trace.0.borrow().is_empty());
    assert_eq!(block_on(pin!(search).next()), Some(Ok(Some(2))));
    assert_eq!(
        trace.0.into_inner(),
        [
            Read(1),
            Called(1),
            Finished(1),
            Read(2),
            Called(2),
            Finished(2),
        ]
    );
}

#[test]
fn find_moves_the_first_non_cloneable_match_and_leaves_the_rest_unread() {
    let mut items = [Skip, Match("first"), Match("second"), Invalid].into_iter();
    let found = run(stream::once(&mut items), |items| {
        Find::<Matches>::handle(&App, TAG, items)
    });
    assert_eq!(found, Ok(Some(Match("first"))));
    assert_eq!(items.as_slice(), [Match("second"), Invalid]);
}

#[test]
fn any_stops_at_the_first_match_before_a_later_error() {
    let mut items = [Skip, Match("first"), Invalid].into_iter();
    assert_eq!(
        run(stream::once(&mut items), |items| Any::<Matches>::handle(
            &App, TAG, items
        )),
        Ok(true)
    );
    assert_eq!(items.as_slice(), [Invalid]);
}

#[test]
fn all_stops_at_the_first_rejection_before_a_later_error() {
    let mut items = [Match("first"), Skip, Invalid].into_iter();
    assert_eq!(
        run(stream::once(&mut items), |items| All::<Matches>::handle(
            &App, TAG, items
        )),
        Ok(false)
    );
    assert_eq!(items.as_slice(), [Invalid]);
}

#[test]
fn find_exhausts_nonmatching_input() {
    let mut items = [Skip, Skip].into_iter();
    assert_eq!(
        run(stream::once(&mut items), |items| Find::<Matches>::handle(
            &App, TAG, items
        )),
        Ok(None)
    );
    assert!(items.as_slice().is_empty());
}

#[test]
fn any_exhausts_nonmatching_input() {
    let mut items = [Skip, Skip].into_iter();
    assert_eq!(
        run(stream::once(&mut items), |items| Any::<Matches>::handle(
            &App, TAG, items
        )),
        Ok(false)
    );
    assert!(items.as_slice().is_empty());
}

#[test]
fn all_exhausts_matching_input() {
    let mut items = [Match("first"), Match("second")].into_iter();
    assert_eq!(
        run(stream::once(&mut items), |items| All::<Matches>::handle(
            &App, TAG, items
        )),
        Ok(true)
    );
    assert!(items.as_slice().is_empty());
}

#[test]
fn find_stops_on_an_error_before_a_match() {
    let mut items = [Skip, Invalid, Match("later")].into_iter();
    assert_eq!(
        run(stream::once(&mut items), |items| Find::<Matches>::handle(
            &App, TAG, items
        )),
        Err("invalid item")
    );
    assert_eq!(items.as_slice(), [Match("later")]);
}

#[test]
fn any_stops_on_an_error_before_a_match() {
    let mut items = [Skip, Invalid, Match("later")].into_iter();
    assert_eq!(
        run(stream::once(&mut items), |items| Any::<Matches>::handle(
            &App, TAG, items
        )),
        Err("invalid item")
    );
    assert_eq!(items.as_slice(), [Match("later")]);
}

#[test]
fn all_stops_on_an_error_before_a_rejection() {
    let mut items = [Match("first"), Invalid, Skip].into_iter();
    assert_eq!(
        run(stream::once(&mut items), |items| All::<Matches>::handle(
            &App, TAG, items
        )),
        Err("invalid item")
    );
    assert_eq!(items.as_slice(), [Skip]);
}

#[test]
fn dropping_a_pending_search_leaves_the_next_item_unread() {
    let mut items = [Skip, Match("later")].into_iter();
    {
        let search =
            stream::once(&mut items).then(|input| Find::<Matches>::handle(&App, TAG, input));
        assert!(block_on(poll_once(pin!(search).next())).is_none());
    }
    assert_eq!(items.as_slice(), [Match("later")]);
}
