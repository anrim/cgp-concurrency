//! Prepare the graph once and admit one request per read.
#![expect(
    clippy::needless_lifetimes,
    reason = "the generated CGP marker omits the prepared stage borrowing App"
)]
extern crate alloc;

use core::marker::PhantomData;
use core::num::NonZeroUsize;

use cgp::field::traits::HasField;
use cgp::prelude::*;
use cgp_concurrency::runtime::{CancellationToken, Cancelled};
use cgp_concurrency::stream::forward::ForwardResults;
use cgp_concurrency::stream::{
    AttachInputs, AttachStream, CooperativeReads, Drain, OnCancel, Stream,
};
use cgp_handler::{Computer, ComputerComponent};
use futures_util::StreamExt;

use super::NonEmpty;
use super::jobs::{Run, Wire};
use super::request::{JobLimit, Request};
use super::values::Roots;
use crate::handlers::Wiring;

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
    P: AttachInputs<App, S, Mode, Via>,
    Mode: OnCancel<App, P::Item>,
{
    let upstream = Mode::cancellation(app, None);
    let first_graph = upstream.is_none();
    let cancellation = upstream.unwrap_or_else(|| (token.clone(), || App::raise_error(Cancelled)));
    previous
        .inputs(source, first_graph.then(|| cancellation.clone()))
        .map(move |item| P::admit(Some(&cancellation), item))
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

impl<App, Code, Previous, Graph, S, Mode, Via> AttachStream<S, Drain<App::Error, Mode>, Via>
    for Prepared<'_, App, Code, Previous, Graph>
where
    S: Stream,
    Previous: AttachInputs<App, S, Mode, Via>,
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
    pub(super) fn attach_with<S: Stream, Mode, Via>(
        self,
        source: S,
        run: impl Run<Roots<Previous::Item, Graph::Roots>, Graph::Output, App::Error>,
    ) -> impl Stream<Item = Result<Graph::Output, App::Error>>
    where
        Previous: AttachInputs<App, S, Mode, Via>,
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
