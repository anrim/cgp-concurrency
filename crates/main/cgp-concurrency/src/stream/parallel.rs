//! Attach one parallel group per input, without buffering requests.
use cgp::prelude::*;
use cgp_handler::{Computer, ComputerComponent, Handler};
use futures_util::StreamExt;

use super::admission::GroupMode;
use super::dispatch::StreamGroup;
use super::lifecycle::{Combine, Prepare};
use super::{
    AttachInputs, AttachStream, AttachWithMode, CooperativeReads, Forward, OnCancel, Stream,
    StreamLifecycle,
};

/// Runs one group per item, waiting for all branches before reading again.
pub struct PreparedParallel<'a, App, Code, Group, Previous> {
    pub(super) app: &'a App,
    pub(super) previous: Previous,
    marker: PhantomData<fn() -> (Code, Group)>,
}

#[cgp_impl(crate::ParallelHandlers<Jobs, Select>)]
impl<'a, App, Code, Jobs, Select, Previous> Computer<Code, Previous> for &'a App
where
    Jobs: StreamLifecycle<App>,
    Jobs::Lifecycle: Combine<Forward>,
    <Jobs::Lifecycle as Combine<Forward>>::Policy: Prepare<
            App,
            PreparedParallel<'a, App, Code, crate::ParallelHandlers<Jobs, Select>, Previous>,
        >,
{
    type Output = <<Jobs::Lifecycle as Combine<Forward>>::Policy as Prepare<
        App,
        PreparedParallel<'a, App, Code, crate::ParallelHandlers<Jobs, Select>, Previous>,
    >>::Output;

    fn compute(&self, _: PhantomData<Code>, previous: Previous) -> Self::Output {
        <Jobs::Lifecycle as Combine<Forward>>::Policy::prepare(
            *self,
            PreparedParallel {
                app: self,
                previous,
                marker: PhantomData,
            },
        )
    }
}

impl<App, Code, Group, Previous, S, Mode, Via> AttachStream<S, GroupMode<App::Error, Mode>, Via>
    for PreparedParallel<'_, App, Code, Group, Previous>
where
    S: Stream,
    Previous: AttachInputs<App, S, Mode, Via>,
    Mode: OnCancel<App, Previous::Item>,
    App: HasErrorType,
    Group: Handler<App, Code, Previous::Item> + StreamLifecycle<App>,
    Group::Dispatch: StreamGroup<App, Code, Group, Previous::Item>,
{
    type Item = Result<Group::Output, App::Error>;

    fn attach(self, source: S) -> impl Stream<Item = Self::Item> {
        self.attach_mode(source, None)
    }
}

impl<App, Code, Group, Previous, S, Mode, Via> AttachWithMode<S, GroupMode<App::Error, Mode>, Via>
    for PreparedParallel<'_, App, Code, Group, Previous>
where
    S: Stream,
    Previous: AttachInputs<App, S, Mode, Via>,
    Mode: OnCancel<App, Previous::Item>,
    App: HasErrorType,
    Group: Handler<App, Code, Previous::Item> + StreamLifecycle<App>,
    Group::Dispatch: StreamGroup<App, Code, Group, Previous::Item>,
{
    fn attach_mode(
        self,
        source: S,
        mode: Option<GroupMode<App::Error, Mode>>,
    ) -> impl Stream<Item = Self::Item> {
        let downstream = mode.map(|mode| mode.0);
        let cancellation = downstream
            .clone()
            .or_else(|| Mode::cancellation(self.app, None));
        let inputs = self.previous.inputs(source, downstream);
        CooperativeReads.attach(inputs).then(move |item| {
            let cancellation = cancellation.clone();
            async move {
                let input = Previous::admit(cancellation.as_ref(), item)?;
                let Some(stop) = cancellation else {
                    return Group::handle(self.app, PhantomData::<Code>, input).await;
                };
                Group::Dispatch::run(self.app, input, stop).await
            }
        })
    }
}
