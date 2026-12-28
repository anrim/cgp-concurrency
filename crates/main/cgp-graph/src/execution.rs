//! A direct call attaches the same stage to a singleton stream.
#![expect(
    clippy::needless_lifetimes,
    reason = "the generated CGP marker omits the prepared stage borrowing App"
)]
extern crate alloc;

use alloc::sync::Arc;
use core::future::{Ready, ready};
use core::num::NonZeroUsize;
use core::pin::pin;
use core::sync::atomic::{AtomicBool, Ordering};
use core::task::Poll;

use cgp::base::types::{Cons, Nil};
use cgp::field::traits::{FieldGetter, HasField};
use cgp::prelude::*;
use cgp_concurrency::StreamPipeline;
use cgp_concurrency::runtime::{CancellationToken, Cancelled};
use cgp_concurrency::stream::{AttachStream, Map, PreparedMap, Stream};
use cgp_handler::{Computer, ComputerComponent, Handler, HandlerComponent};
use futures_util::StreamExt;
use futures_util::stream::{Once, once, poll_fn};

use crate::Dag;

mod owned;

struct One;

impl<App, Stage> FieldGetter<App, Stage> for One {
    type Value = NonZeroUsize;

    fn get_field(_: &App, _: PhantomData<Stage>) -> &NonZeroUsize {
        &NonZeroUsize::MIN
    }
}

// The same stream polls intake and delivery serially, so the flag only
// records a missed dispatch. Arc keeps the stage movable across threads.
struct Cutoff<'a> {
    token: &'a CancellationToken,
    skipped: AtomicBool,
}

struct Intake<'a, Previous> {
    cutoff: Arc<Cutoff<'a>>,
    previous: Previous,
}

impl<S: Stream, Previous: AttachStream<S>> AttachStream<S> for Intake<'_, Previous> {
    type Item = Previous::Item;

    fn attach(self, source: S) -> impl Stream<Item = Self::Item> {
        let token = self.cutoff.token;
        self.previous
            .attach(source)
            .take_until(token.cancelled())
            .take_while(move |_| {
                let cancelled = token.is_cancelled();
                if cancelled {
                    self.cutoff.skipped.store(true, Ordering::Relaxed);
                }
                ready(!cancelled)
            })
    }
}

pub struct Prepared<'a, App, Code, Job, Previous> {
    cutoff: Arc<Cutoff<'a>>,
    map: PreparedMap<'a, App, Code, Job, Intake<'a, Previous>>,
}

#[cgp_impl(Dag<Cons<Job, Nil>>)]
impl<'a, App, Code, Job, Previous> Computer<Code, Previous> for &'a App
where
    App: HasField<Symbol!("cancel"), Value = CancellationToken>,
{
    type Output = Prepared<'a, App, Code, Job, Previous>;

    fn compute(&self, tag: PhantomData<Code>, previous: Previous) -> Self::Output {
        let cutoff = Arc::new(Cutoff {
            token: App::get_field(*self, PhantomData::<Symbol!("cancel")>),
            skipped: AtomicBool::new(false),
        });
        let intake = Intake {
            cutoff: cutoff.clone(),
            previous,
        };
        let map = Map::<Job, One>::compute(self, tag, intake);
        Prepared { cutoff, map }
    }
}

impl<'a, App, Code, Job, Previous, S> AttachStream<S> for Prepared<'a, App, Code, Job, Previous>
where
    S: Stream,
    Previous: AttachStream<S>,
    App: CanRaiseError<Cancelled>,
    Job: Handler<App, Code, Previous::Item>,
    PreparedMap<'a, App, Code, Job, Intake<'a, Previous>>:
        AttachStream<S, Item = Result<Job::Output, App::Error>>,
{
    type Item = Result<Job::Output, App::Error>;

    fn attach(self, source: S) -> impl Stream<Item = Self::Item> {
        Dag::<Cons<Job, Nil>>::check::<App, Code, Previous::Item, Job::Output, _>();
        let token = self.cutoff.token;
        let settled = self.map.attach(source).map(move |result| {
            if token.is_cancelled() {
                Err(App::raise_error(Cancelled))
            } else {
                result
            }
        });
        // Only a pull interrupted before dispatch lacks a map outcome.
        let skipped = poll_fn(move |_| {
            let skipped = self.cutoff.skipped.swap(false, Ordering::Relaxed);
            Poll::Ready(skipped.then(|| Err(App::raise_error(Cancelled))))
        });
        settled.chain(skipped)
    }
}

#[cgp_impl(Dag<Cons<Job, Nil>>)]
#[use_type(HasErrorType.Error)]
impl<Code, Job, Input> Handler<Code, Input>
where
    Self: HasField<Symbol!("cancel"), Value = CancellationToken> + CanRaiseError<Cancelled>,
    Job: Handler<Self, Code, Input>,
    for<'a> Prepared<'a, Self, Code, Job, ()>:
        AttachStream<Once<Ready<Input>>, Item = Result<Job::Output, Error>>,
{
    type Output = Job::Output;

    async fn handle(&self, tag: PhantomData<Code>, input: Input) -> Result<Self::Output, Error> {
        let stream = Dag::<Cons<Job, Nil>>::stream(self, tag, once(ready(input)));
        single_result::<Self, _>(stream).await
    }
}

// With a singleton source, only cancellation before intake can yield no item.
async fn single_result<App: CanRaiseError<Cancelled>, Output>(
    stream: impl Stream<Item = Result<Output, App::Error>>,
) -> Result<Output, App::Error> {
    pin!(stream)
        .next()
        .await
        .unwrap_or_else(|| Err(App::raise_error(Cancelled)))
}
