//! Bounded maps and filters share admission, ordered collection and task cleanup.

use alloc::vec::Vec;
use core::num::NonZeroUsize;
use core::pin::pin;

use cgp::prelude::*;
use cgp_handler::Handler;
use futures_util::{FutureExt, StreamExt};

use crate::executor::{BindBranches, StartBranch};
use crate::stream::{Stream, dispatch_bounded};

mod filter;
mod filter_map;
mod map;

pub use filter::Filter;
pub use filter_map::FilterMap;
pub use map::{CollectMap, Map};

async fn run_batch<Exec, App, Code, Branch, Inputs, T>(
    app: &App,
    source: impl FnOnce() -> Inputs,
    limit: NonZeroUsize,
    select: impl Fn(Branch::Output) -> Option<T>,
) -> Vec<Result<T, App::Error>>
where
    App: HasErrorType,
    Inputs: Stream,
    Branch: Handler<App, Code, Inputs::Item>,
    Exec: BindBranches<App> + StartBranch<App, Code, Branch, Inputs::Item>,
{
    let bound = Exec::bind(app);
    let requests = source().enumerate();
    let mut ready = pin!(dispatch_bounded(
        bound,
        requests,
        limit,
        |bound, (index, input)| { Exec::start(bound, input).map(move |result| (index, result)) }
    ));
    let mut results = Vec::new();
    let mut skipped = false;
    while let Some((index, result)) = ready.next().await {
        if index >= results.len() {
            results.resize_with(index + 1, || None);
        }
        let selected = result.map(&select).transpose();
        skipped |= selected.is_none();
        results[index] = selected;
    }

    // Only skips leave empty slots. Compact them in order and release excess
    // capacity so a small selection need not retain the whole batch allocation.
    if skipped {
        results.retain(Option::is_some);
        results.shrink_to_fit();
    }
    // The exact length lets collect reuse the buffer for compatible layouts.
    results
        .into_iter()
        .map(|slot| slot.expect("every remaining slot has a result"))
        .collect()
}

#[cfg(test)]
mod tests {
    use alloc::rc::Rc;
    use alloc::vec::Vec;
    use core::convert::Infallible;
    use core::iter::{from_fn, once};
    use core::num::NonZeroUsize;

    use cgp::prelude::{HasErrorType, HasField};
    use cgp_handler::ReturnInput;
    use futures_lite::future::{block_on, poll_once};

    use super::Map;

    #[derive(HasField)]
    struct App {
        map_limit: NonZeroUsize,
    }

    impl crate::HasAsyncExecutor for App {
        type Executor = crate::InlineExecution;
    }

    impl HasErrorType for App {
        type Error = ();
    }

    const APP: App = App {
        map_limit: NonZeroUsize::MIN,
    };

    #[test]
    fn empty_input_finishes_on_the_first_poll() {
        use cgp_handler::AsyncComputer;
        let map = super::CollectMap::<ReturnInput>::compute_async(
            &APP,
            core::marker::PhantomData::<()>,
            futures_lite::stream::empty::<Infallible>(),
        );
        assert_eq!(block_on(poll_once(map)), Some(Vec::new()));
    }

    #[test]
    fn dropping_an_unpolled_map_releases_its_input_without_reading_it() {
        let item = Rc::new(());
        let held = Rc::downgrade(&item);
        let inputs = once(item).inspect(|_| panic!("unpolled map read its input"));
        let map = Map::<ReturnInput>::map(&APP, inputs);

        assert!(held.upgrade().is_some());
        drop(map);
        assert!(held.upgrade().is_none());
    }

    #[test]
    fn refill_stops_at_the_first_end_of_input() {
        let mut steps = [Some(7), None, Some(9)].into_iter();
        let inputs = from_fn(|| steps.next().flatten());
        let map = Map::<ReturnInput>::map(&APP, inputs);

        assert_eq!(block_on(map), [Ok(7)]);
        assert_eq!(steps.next(), Some(Some(9)));
    }
}
