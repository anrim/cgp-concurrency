use core::iter::from_fn;
use core::pin::pin;

use async_channel::{RecvError, bounded};
use cgp_concurrency_tests::prefilled_inbox;

use crate::fixture::{App, assert_inbox_released};

#[test]
fn refills_after_error_and_success_while_first_item_is_pending() {
    let app = App::new(2);
    let (first, first_inbox) = bounded(1);
    let (second, second_inbox) = bounded(1);
    let (third, third_inbox) = bounded(1);
    let (fourth, fourth_inbox) = prefilled_inbox("fourth");

    let mut inboxes = [first_inbox, second_inbox, third_inbox, fourth_inbox].into_iter();
    // Discover the input length during admission.
    let inputs = from_fn(move || inboxes.next());
    let mut map = pin!(app.map_inboxes(cgp_concurrency::stream::iter(inputs)));
    let wake = app.expect_pending(map.as_mut(), 2, 0);

    wake.assert_triggered_by(|| assert!(second.close()));
    let wake = app.expect_pending(map.as_mut(), 3, 1);
    assert_inbox_released(&second);

    wake.assert_triggered_by(|| third.try_send("third").unwrap());
    let wake = app.expect_pending(map.as_mut(), 4, 3);
    assert_inbox_released(&third);
    assert_inbox_released(&fourth);

    wake.assert_triggered_by(|| first.try_send("first").unwrap());
    let results = app.expect_ready(map, 4);
    assert_eq!(
        results,
        [Ok("first"), Err(RecvError), Ok("third"), Ok("fourth")]
    );
}

#[test]
fn nested_maps_read_each_stage_limit_once_per_invocation() {
    use core::cell::Cell;
    use core::num::NonZeroUsize;

    use async_channel::Receiver;
    use cgp::component::UseContext;
    use cgp::field::traits::HasField;
    use cgp::prelude::*;
    use cgp_concurrency::prelude::*;
    use cgp_handler::Promote;

    use crate::fixture::try_finish;

    type Items = Map<Read, UseContext>;
    type Batches = Map<Promote<Items>, UseContext>;

    struct Limits {
        batches: NonZeroUsize,
        items: NonZeroUsize,
        batch_reads: Cell<usize>,
        item_reads: Cell<usize>,
        release: Receiver<()>,
    }

    impl HasField<Batches> for Limits {
        type Value = NonZeroUsize;

        fn get_field(&self, _: PhantomData<Batches>) -> &NonZeroUsize {
            self.batch_reads.set(self.batch_reads.get() + 1);
            &self.batches
        }
    }

    impl HasField<Items> for Limits {
        type Value = NonZeroUsize;

        fn get_field(&self, _: PhantomData<Items>) -> &NonZeroUsize {
            self.item_reads.set(self.item_reads.get() + 1);
            &self.items
        }
    }

    delegate_components! { Limits { AsyncExecutorComponent: InlineExecution } }

    impl HasErrorType for Limits {
        type Error = ();
    }

    #[cgp_impl(new Read)]
    impl Handler<(), &Cell<usize>> for Limits {
        type Output = ();

        async fn handle(&self, _: PhantomData<()>, started: &Cell<usize>) -> Result<(), ()> {
            started.set(started.get() + 1);
            let _ = self.release.recv().await;
            Ok(())
        }
    }

    let (release, wait) = bounded(1);
    let app = Limits {
        batches: NonZeroUsize::new(2).unwrap(),
        items: NonZeroUsize::new(3).unwrap(),
        batch_reads: Cell::new(0),
        item_reads: Cell::new(0),
        release: wait,
    };
    let started = [const { Cell::new(0) }; 3];
    let batches = started.each_ref().map(|count| [count; 4]);
    let mut run = pin!(Batches::map(&app, stream::iter(batches.map(stream::iter))));

    let wake = try_finish(run.as_mut()).unwrap_err();
    assert_eq!(started.each_ref().map(Cell::get), [3, 3, 0]);
    assert_eq!((app.batch_reads.get(), app.item_reads.get()), (1, 2));

    wake.assert_triggered_by(|| assert!(release.close()));
    assert!(try_finish(run).is_ok());
    assert_eq!(started.each_ref().map(Cell::get), [4, 4, 4]);
    assert_eq!((app.batch_reads.get(), app.item_reads.get()), (1, 3));
}

#[test]
fn filter_map_keeps_a_selected_none() {
    use cgp_concurrency::prelude::{FilterMap, ReturnInput};

    let app = App::new(2);
    let inputs = [None, Some(None), Some(Some(7)), None];
    let run = FilterMap::<ReturnInput>::filter_map(&app, cgp_concurrency::stream::iter(inputs));
    assert_eq!(futures_lite::future::block_on(run), [Ok(None), Ok(Some(7))]);
}

#[test]
fn filter_map_drains_an_all_skipped_batch_with_one_slot() {
    use core::cell::Cell;

    use cgp_concurrency::prelude::{FilterMap, ReturnInput};

    let app = App::new(1);
    let reads = Cell::new(0);
    let inputs = [None::<u8>; 3]
        .into_iter()
        .inspect(|_| reads.set(reads.get() + 1));
    let run = FilterMap::<ReturnInput>::filter_map(&app, cgp_concurrency::stream::iter(inputs));
    assert!(futures_lite::future::block_on(run).is_empty());
    assert_eq!(reads.get(), 3);
}

#[test]
fn filter_map_reads_its_own_limit_once_and_refills_after_skips() {
    use core::cell::Cell;
    use core::num::NonZeroUsize;

    use async_channel::Receiver;
    use cgp::component::UseContext;
    use cgp::field::traits::HasField;
    use cgp::prelude::*;
    use cgp_concurrency::prelude::*;

    use crate::fixture::try_finish;

    struct Select;
    struct Limits(Cell<usize>);
    type Stage = FilterMap<Read, UseContext>;
    type Decision = Result<Option<u8>, &'static str>;

    delegate_components! {
        Limits {
            AsyncExecutorComponent: InlineExecution,
            AsyncComputerComponent: Stage,
        }
    }

    impl HasErrorType for Limits {
        type Error = &'static str;
    }

    impl HasField<Stage> for Limits {
        type Value = NonZeroUsize;

        fn get_field(&self, _: PhantomData<Stage>) -> &NonZeroUsize {
            const TWO: NonZeroUsize = NonZeroUsize::new(2).unwrap();
            self.0.set(self.0.get() + 1);
            &TWO
        }
    }

    delegate_components! { Read { stream::StreamLifecycleComponent: stream::Inherit } }

    #[cgp_impl(new Read)]
    impl Handler<Select, Receiver<Decision>> for Limits {
        type Output = Option<u8>;

        async fn handle(&self, _: PhantomData<Select>, inbox: Receiver<Decision>) -> Decision {
            inbox.recv().await.unwrap()
        }
    }

    let app = Limits(Cell::new(0));
    let tag = PhantomData::<Select>;
    let (first, pending) = bounded(1);
    let (skip, second) = bounded(1);
    let (_, third) = prefilled_inbox(Err("third"));
    let (_, last) = prefilled_inbox(Ok(Some(4)));
    let reads = Cell::new(0);
    let inputs = [pending, second, third, last]
        .into_iter()
        .inspect(|_| reads.set(reads.get() + 1));
    let mut run = pin!(app.compute_async(tag, stream::iter(inputs)));
    assert_eq!((app.0.get(), reads.get()), (0, 0));
    let wake = try_finish(run.as_mut()).unwrap_err();
    assert_eq!((app.0.get(), reads.get()), (1, 2));
    wake.assert_triggered_by(|| skip.try_send(Ok(None)).unwrap());
    let wake = try_finish(run.as_mut()).unwrap_err();
    // Admitting the fourth item proves the third failed while the first was pending.
    assert_eq!((app.0.get(), reads.get()), (1, 4));
    wake.assert_triggered_by(|| first.try_send(Err("first")).unwrap());
    assert_eq!(
        futures_lite::future::block_on(run),
        [Err("first"), Err("third"), Ok(4)]
    );
    assert_eq!(app.0.get(), 1);

    let empty = futures_lite::stream::empty::<Receiver<Decision>>();
    assert!(futures_lite::future::block_on(app.compute_async(tag, empty)).is_empty());
    assert_eq!(app.0.get(), 2);

    let live = Stage::stream(
        &app,
        tag,
        futures_lite::stream::empty::<Receiver<Decision>>(),
    );
    assert_eq!(app.0.get(), 3);
    assert!(
        futures_lite::future::block_on(futures_lite::StreamExt::collect::<Vec<_>>(live)).is_empty()
    );
    assert_eq!(app.0.get(), 3);
}
