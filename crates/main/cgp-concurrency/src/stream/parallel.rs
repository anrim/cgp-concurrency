//! Attach one parallel group per input, without buffering requests.
use cgp::prelude::*;
use cgp_handler::{Computer, ComputerComponent, Handler};
use futures_util::StreamExt;

use super::{AttachStream, CooperativeReads, Stream};

/// Runs one group per item, waiting for all branches before reading again.
pub struct PreparedParallel<'a, App, Code, Group, Previous> {
    app: &'a App,
    previous: Previous,
    marker: PhantomData<fn() -> (Code, Group)>,
}

#[cgp_impl(crate::ParallelHandlers<Jobs, Select>)]
impl<'a, App, Code, Jobs, Select, Previous> Computer<Code, Previous> for &'a App {
    type Output = PreparedParallel<'a, App, Code, crate::ParallelHandlers<Jobs, Select>, Previous>;

    fn compute(&self, _: PhantomData<Code>, previous: Previous) -> Self::Output {
        PreparedParallel {
            app: self,
            previous,
            marker: PhantomData,
        }
    }
}

impl<App, Code, Group, Previous, S> AttachStream<S>
    for PreparedParallel<'_, App, Code, Group, Previous>
where
    S: Stream,
    Previous: AttachStream<S>,
    App: HasErrorType,
    Group: Handler<App, Code, Previous::Item>,
{
    type Item = Result<Group::Output, App::Error>;

    fn attach(self, source: S) -> impl Stream<Item = Self::Item> {
        CooperativeReads
            .attach(self.previous.attach(source))
            .then(move |item| Group::handle(self.app, PhantomData::<Code>, item))
    }
}
