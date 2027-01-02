//! Run a checked graph as a handler or as a stream stage.
use core::future::{Ready, ready};
use core::marker::PhantomData;
use core::pin::pin;

use cgp::base::types::Cons;
use cgp::field::traits::HasField;
use cgp::prelude::*;
use cgp_concurrency::StreamPipeline;
use cgp_concurrency::runtime::{CancellationToken, Cancelled};
use cgp_concurrency::stream::forward::ForwardResults;
use cgp_concurrency::stream::{AttachStream, Drain, Forwarded, Stream, StreamLifecycleComponent};
use cgp_handler::{Handler, HandlerComponent};
use futures_util::StreamExt;
use futures_util::stream::{Once, once};

mod jobs;
mod request;
mod stream;
mod values;
mod worker;

use request::JobLimit;
use stream::Prepared;

use crate::DagHandlers;
use crate::handlers::Wiring;
use crate::topology::Topology;

type NonEmpty<First, Tail, Edges, Positions, Bindings, Name = ()> =
    DagHandlers<Topology<Cons<First, Tail>, Edges, Positions, Name>, Bindings>;

// Let enclosing maps and parallel groups stop intake on the graph token.
delegate_components! {
    <Graph, Bindings> DagHandlers<Graph, Bindings> {
        StreamLifecycleComponent: cgp_concurrency::stream::WatchCancellation,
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
