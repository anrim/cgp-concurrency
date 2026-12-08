use core::iter::from_fn;
use core::pin::pin;

use async_channel::{RecvError, bounded};

use crate::fixture::{App, assert_inbox_released, prefilled_inbox};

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
    let mut map = pin!(app.map_inboxes(inputs));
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
    let mut run = pin!(Batches::map(&app, batches));

    let wake = try_finish(run.as_mut()).unwrap_err();
    assert_eq!(started.each_ref().map(Cell::get), [3, 3, 0]);
    assert_eq!((app.batch_reads.get(), app.item_reads.get()), (1, 2));

    wake.assert_triggered_by(|| assert!(release.close()));
    assert!(try_finish(run).is_ok());
    assert_eq!(started.each_ref().map(Cell::get), [4, 4, 4]);
    assert_eq!((app.batch_reads.get(), app.item_reads.get()), (1, 3));
}
