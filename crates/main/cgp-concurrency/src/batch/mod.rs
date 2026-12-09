//! Bounded maps and filters share admission, ordered collection and task cleanup.

use alloc::vec::Vec;
use core::borrow::Borrow;
use core::num::NonZeroUsize;

use cgp::prelude::*;
use cgp_handler::Handler;
use futures_util::stream::{FuturesUnordered, StreamExt};

use crate::HasAsyncExecutor;
use crate::executor::{BindBranches, StartBranch};

mod filter;
mod filter_map;
mod map;

pub use filter::Filter;
pub use filter_map::FilterMap;
pub use map::Map;

async fn run_batch<App, Code, Branch, Inputs, T>(
    app: &App,
    inputs: Inputs,
    limit: NonZeroUsize,
    select: impl Fn(Branch::Output) -> Option<T>,
) -> Vec<Result<T, App::Error>>
where
    App: HasAsyncExecutor + HasErrorType,
    Inputs: IntoIterator,
    Branch: Handler<App, Code, Inputs::Item>,
    App::Executor: BindBranches<App> + StartBranch<App, Code, Branch, Inputs::Item>,
{
    let bound = App::Executor::bind(app);
    let mut inputs = inputs.into_iter().fuse();
    let mut in_flight = FuturesUnordered::new();
    let mut results = Vec::new();
    let mut skipped = false;

    loop {
        for input in inputs.by_ref().take(limit.get() - in_flight.len()) {
            let index = results.len();
            results.push(None);
            let work = App::Executor::start(bound.borrow(), input);
            in_flight.push(async move { (index, work.await) });
        }

        let Some((index, result)) = in_flight.next().await else {
            break;
        };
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
    use core::iter::{empty, from_fn, once};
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
        let map = Map::<ReturnInput>::map(&APP, empty::<Infallible>());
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
