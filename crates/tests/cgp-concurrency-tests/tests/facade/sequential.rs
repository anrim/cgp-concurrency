use core::marker::PhantomData;
use core::pin::pin;
use std::rc::Rc;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream;
use cgp_concurrency_tests::try_finish;
use cgp_handler::{HandlerRef, HandlerRefComponent};
use futures_lite::StreamExt;
use futures_lite::future::{block_on, poll_once};

struct App;
type Read = Rc<()>;
const TAG: PhantomData<Read> = PhantomData;

impl HasErrorType for App {
    type Error = &'static str;
}

#[cgp_impl(new Positive)]
impl HandlerRef<Read, i32> for App {
    type Output = bool;
    fn handle_ref(
        &self,
        _: PhantomData<Read>,
        value: &i32,
    ) -> impl Future<Output = Result<bool, &'static str>> {
        core::future::ready(if *value < 0 {
            Err("invalid")
        } else {
            Ok(*value > 0)
        })
    }
}

#[cgp_impl(new Debit)]
impl Handler<Read, (i32, i32)> for App {
    type Output = i32;
    fn handle(
        &self,
        _: PhantomData<Read>,
        (balance, amount): (i32, i32),
    ) -> impl Future<Output = Result<i32, &'static str>> {
        core::future::ready(if amount < 0 {
            Err("invalid")
        } else {
            Ok(balance - amount)
        })
    }
}

fn transferable<F: Future + Send>(run: F) -> F::Output {
    block_on(run)
}

#[test]
fn decisions_and_errors_leave_the_rest_of_an_open_feed_unread() {
    let (feed, items) = async_channel::unbounded();
    for item in [0, 7, -1, 0, 3, 5, -1, 9] {
        feed.try_send(item).unwrap();
    }
    let mut items = pin!(items);
    assert_eq!(
        transferable(stream::Find::<Positive>::handle(&App, TAG, items.as_mut())),
        Ok(Some(7))
    );
    assert_eq!(
        transferable(Any::<Positive>::any_stream(&App, TAG, items.as_mut())),
        Err("invalid")
    );
    assert_eq!(
        transferable(All::<Positive>::all_stream(&App, TAG, items.as_mut())),
        Ok(false)
    );
    assert_eq!(
        transferable(stream::Any::<Positive>::handle(&App, TAG, items.as_mut())),
        Ok(true)
    );
    assert_eq!(
        transferable(Reduce::<Debit>::reduce_stream(&App, TAG, items.as_mut())),
        Err("invalid")
    );
    assert_eq!(block_on(items.next()), Some(9));
}

#[test]
fn closure_decides_empty_search_and_reduction() {
    let (feed, source) = async_channel::bounded::<i32>(1);
    let mut items = pin!(source);
    {
        let mut reduce = pin!(stream::Reduce::<Debit>::handle(&App, TAG, items.as_mut()));
        try_finish(reduce.as_mut())
            .unwrap_err()
            .assert_triggered_by(|| drop(feed));
        assert!(matches!(try_finish(reduce), Ok(Ok(None))));
    }
    assert_eq!(
        transferable(Find::<Positive>::find_stream(&App, TAG, items.as_mut())),
        Ok(None)
    );
    assert_eq!(
        transferable(Any::<Positive>::any_stream(&App, TAG, items.as_mut())),
        Ok(false)
    );
    assert_eq!(
        transferable(stream::All::<Positive>::handle(&App, TAG, items.as_mut())),
        Ok(true)
    );
    assert_eq!(
        transferable(Reduce::<Debit>::reduce_stream(&App, TAG, stream::once(-1))),
        Ok(Some(-1))
    );
    assert_eq!(
        transferable(Reduce::<Debit>::reduce_stream(
            &App,
            TAG,
            stream::iter([20, 5, 3])
        )),
        Ok(Some(12))
    );
}

#[test]
fn cancelling_a_search_at_a_yield_preserves_its_borrowed_tail() {
    use std::cell::Cell;
    let reads = Cell::new(0);
    let mut source = stream::iter(0..16_384).map(|i| {
        reads.set(i + 1);
        0
    });
    let run = Find::<Positive>::find_stream(&App, TAG, &mut source);
    assert!(block_on(poll_once(run)).is_none());
    let consumed = reads.get();
    assert!((1..16_384).contains(&consumed));
    assert_eq!(block_on(source.next()), Some(0));
    assert_eq!(reads.get(), consumed + 1);
}
