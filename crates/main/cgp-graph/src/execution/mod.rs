//! Attach a graph to a stream. A direct call runs the same stage on one request.
#![expect(
    clippy::needless_lifetimes,
    reason = "the generated CGP marker omits the prepared stage borrowing App"
)]
extern crate alloc;

use core::future::{Ready, ready};
use core::marker::PhantomData;
use core::num::NonZeroUsize;
use core::pin::pin;

use cgp::base::types::Cons;
use cgp::field::impls::UseField;
use cgp::field::traits::HasField;
use cgp::prelude::*;
use cgp_concurrency::StreamPipeline;
use cgp_concurrency::runtime::{CancellationToken, Cancelled};
use cgp_concurrency::stream::forward::{ForwardResults, PrepareDirect};
use cgp_concurrency::stream::{
    AttachStream, CooperativeReads, Drain, Forwarded, OnCancel, Stream, UntilCancelled,
};
use cgp_handler::{Computer, ComputerComponent, Handler, HandlerComponent};
use futures_util::StreamExt;
use futures_util::stream::{Once, once};

mod jobs;
mod request;
mod values;
mod worker;

use jobs::{Run, Wire};
use request::{JobLimit, Request};
use values::Roots;

use crate::DagHandlers;
use crate::handlers::Wiring;
use crate::topology::Topology;

type NonEmpty<First, Tail, Edges, Positions, Bindings, Name = ()> =
    DagHandlers<Topology<Cons<First, Tail>, Edges, Positions, Name>, Bindings>;

// Let an outer Map stop intake on the same token as each request.
delegate_components! {
    <Graph, Bindings> DagHandlers<Graph, Bindings> {
        CancellationToken: UseField<Symbol!("cancel")>,
    }
}

// Only interrupt idle intake. An upstream graph stops its own intake
// and may still need to finish a request and deliver its first error.
fn requests<App, S, P, Mode, Via>(
    app: &App,
    previous: P,
    source: S,
    token: &CancellationToken,
) -> impl Stream<Item = Result<P::Item, App::Error>>
where
    App: CanRaiseError<Cancelled>,
    S: Stream,
    P: AttachStream<S, Mode, Via>,
    Mode: OnCancel<App, P::Item>,
{
    let inputs = previous.attach(source);
    if let Some(drain) = Mode::token(app) {
        inputs
            .map(move |item| Mode::admit(Some(drain), item))
            .left_stream()
    } else {
        UntilCancelled(token)
            .attach(inputs)
            .map(move |item| {
                // Cancellation can also happen inside the source's poll.
                if token.is_cancelled() {
                    Err(App::raise_error(Cancelled))
                } else {
                    Ok(item)
                }
            })
            .right_stream()
    }
}

// A one-item stream can end without a result only if cancelled before the pull.
async fn single_result<App: CanRaiseError<Cancelled>, Output>(
    stream: impl Stream<Item = Result<Output, App::Error>>,
) -> Result<Output, App::Error> {
    pin!(stream)
        .next()
        .await
        .unwrap_or_else(|| Err(App::raise_error(Cancelled)))
}

pub struct Prepared<'a, App, Code, Previous, Graph> {
    app: &'a App,
    token: &'a CancellationToken,
    limit: NonZeroUsize,
    previous: Previous,
    marker: PhantomData<fn() -> (Code, Graph)>,
}

#[cgp_impl(NonEmpty<First, Tail, Edges, Positions, Bindings, Name>)]
impl<'a, App, Code, Previous, First, Tail, Edges, Positions, Bindings, Name>
    Computer<Code, Previous> for &'a App
where
    App: HasField<Symbol!("cancel"), Value = CancellationToken>,
    Tail: JobLimit<App>,
{
    type Output = ForwardResults<
        Prepared<'a, App, Code, Previous, NonEmpty<First, Tail, Edges, Positions, Bindings>>,
    >;

    fn compute(&self, _: PhantomData<Code>, previous: Previous) -> Self::Output {
        ForwardResults(Prepared {
            app: *self,
            token: App::get_field(*self, PhantomData::<Symbol!("cancel")>),
            limit: Tail::limit(*self),
            previous,
            marker: PhantomData,
        })
    }
}

impl<'a, App, Code, Previous: PrepareDirect, Graph> PrepareDirect
    for Prepared<'a, App, Code, Previous, Graph>
{
    type Output = Prepared<'a, App, Code, Previous::Output, Graph>;

    fn prepare_direct(self) -> Self::Output {
        Prepared {
            previous: self.previous.prepare_direct(),
            app: self.app,
            token: self.token,
            limit: self.limit,
            marker: PhantomData,
        }
    }
}

impl<App, Code, Previous, Graph, S, Mode, Via> AttachStream<S, Drain<App::Error, Mode>, Via>
    for Prepared<'_, App, Code, Previous, Graph>
where
    S: Stream,
    Previous: AttachStream<S, Mode, Via>,
    Mode: OnCancel<App, Previous::Item>,
    App: CanRaiseError<Cancelled>,
    Graph: Wiring<App, Code, Previous::Item>,
    Graph::Jobs: Wire<App, Code, Roots<Previous::Item, Graph::Roots>, Graph::Output>,
{
    type Item = Result<Graph::Output, App::Error>;

    fn attach(self, source: S) -> impl Stream<Item = Self::Item> {
        let run = Graph::Jobs::wire(self.app);
        self.attach_with(source, run)
    }
}

impl<'a, App, Code, Previous, Graph> Prepared<'a, App, Code, Previous, Graph>
where
    App: CanRaiseError<Cancelled>,
{
    fn attach_with<S: Stream, Mode, Via>(
        self,
        source: S,
        run: impl Run<Roots<Previous::Item, Graph::Roots>, Graph::Output, App::Error>,
    ) -> impl Stream<Item = Result<Graph::Output, App::Error>>
    where
        Previous: AttachStream<S, Mode, Via>,
        Mode: OnCancel<App, Previous::Item>,
        Graph: Wiring<App, Code, Previous::Item>,
    {
        let token = self.token;
        let limit = self.limit;
        let inputs = CooperativeReads.attach(requests::<App, _, _, Mode, Via>(
            self.app,
            self.previous,
            source,
            token,
        ));
        futures_util::stream::unfold(
            (alloc::boxed::Box::pin(inputs), run),
            move |(mut inputs, run)| async move {
                let result = match inputs.next().await? {
                    Err(cause) => Err(cause),
                    Ok(input) => {
                        let request = Request::new(limit, token);
                        let result = run.run(Roots::new(input), &request).await;
                        request.finish::<App, _>(result)
                    }
                };
                Some((result, (inputs, run)))
            },
        )
    }
}

#[cgp_impl(NonEmpty<First, Tail, Edges, Positions, Bindings, Name>)]
#[use_type(HasErrorType.Error)]
#[uses(
    HasField<Symbol!("cancel"), Value = CancellationToken>,
    CanRaiseError<Cancelled>,
)]
impl<Code, Input, First, Tail, Edges, Positions, Bindings, Name, Output> Handler<Code, Input>
where
    Tail: JobLimit<Self>,
    NonEmpty<First, Tail, Edges, Positions, Bindings>: Wiring<Self, Code, Input, Output = Output>,
    for<'a> ForwardResults<Prepared<'a, Self, Code, (), NonEmpty<First, Tail, Edges, Positions, Bindings>>>:
        AttachStream<Once<Ready<Input>>, Drain<Error>, Forwarded, Item = Result<Output, Error>>,
{
    type Output = Output;

    async fn handle(&self, tag: PhantomData<Code>, input: Input) -> Result<Output, Error> {
        let stream = NonEmpty::<First, Tail, Edges, Positions, Bindings>::stream(
            self,
            tag,
            once(ready(input)),
        );
        single_result::<Self, _>(stream).await
    }
}
