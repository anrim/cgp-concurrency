//! Resolve the lifecycle at setup, before the source is attached.
use cgp::base::types::{Cons, Nil};
use cgp::field::traits::HasField;
use cgp::prelude::*;
use cgp_handler::{ComposeHandlers, Promote, PromoteRef, ReturnInput, TryPromote};

use super::forward::ForwardResults;
use super::{
    Cancellation, PreparedCancellation, PreparedMap, PreparedParallel, PreparedQueue,
    PreparedSelection,
};
use crate::runtime::{CancellationToken, Cancelled};

/// Specify how a handler or prepared stage participates in a live pipeline.
///
/// Use `Inherit` for ordinary map jobs, filter predicates and parallel branches.
/// A graph supplies `WatchCancellation`. An adapter that passes each output through
/// can inherit the preceding stage's policy with `FromStage<P>`.
///
/// ```rust
/// extern crate cgp_core as cgp;
/// use cgp::prelude::*;
/// use cgp_concurrency::stream::{FromStage, Inherit, StreamLifecycleComponent};
/// struct Read;
/// struct Logged<P>(P);
/// delegate_components! { Read { StreamLifecycleComponent: Inherit } }
/// delegate_components! { <P> Logged<P> { StreamLifecycleComponent: FromStage<P> } }
/// ```
///
/// A live group cannot silently assume that an unknown branch has
/// interruptible input. Declare its lifecycle before preparing the group.
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_concurrency::prelude::*;
/// # use cgp_handler::Computer;
/// #[cgp_impl(new Read)]
/// impl Handler<(), u8> for ErrorOnly<()> {
///     type Output = u8;
///     async fn handle(&self, _: PhantomData<()>, item: u8) -> Result<u8, ()> {
///         Ok(item)
///     }
/// }
/// type Checks = ParallelHandlers<Product![Read]>;
/// fn require_plan<P: for<'a> Computer<&'a ErrorOnly<()>, (), ()>>() {}
/// require_plan::<Checks>();
/// ```
///
/// An owned map also requires a lifecycle declaration, even when the job
/// already implements the requested handler.
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_concurrency::prelude::*;
/// # use cgp_concurrency::stream::{AttachStream, OwnedMap};
/// #[cgp_impl(new Read)]
/// impl Handler<(), u8> for ErrorOnly<()> {
///     type Output = u8;
///     async fn handle(&self, _: PhantomData<()>, item: u8) -> Result<u8, ()> {
///         Ok(item)
///     }
/// }
/// fn require_map<P: AttachStream<futures_util::stream::Empty<u8>, Item = Result<u8, ()>>>() {}
/// require_map::<OwnedMap<ErrorOnly<()>, (), Read>>();
/// ```
#[cgp_component(StreamLifecycle)]
pub trait HasStreamLifecycle {
    /// The policy applied to the prepared stage.
    type Lifecycle;
    /// How to dispatch this job when it occupies a map slot.
    type Dispatch;
}

/// Run a handler on the configured executor. A custom group (`GROUP = true`)
/// exposes its first result only when its whole product is ready.
pub struct CallHandler<const GROUP: bool = false>;
/// Keep observing the branches of a live group until they drain.
pub struct RunBranches<Jobs>(PhantomData<fn() -> Jobs>);
/// Dispatch both halves of a composed job under the same stop signal.
pub struct RunPipe<A, B>(PhantomData<fn() -> (A, B)>);

pub trait GroupDispatch<Jobs> {
    type Dispatch;
}

impl<Jobs, Provider: crate::ExecutesHandlers<Jobs>> GroupDispatch<Jobs> for Provider {
    type Dispatch = CallHandler<true>;
}
impl GroupDispatch<Nil> for crate::join::ObservedJoin {
    type Dispatch = RunBranches<Nil>;
}
impl<H, T> GroupDispatch<Cons<H, T>> for crate::join::ObservedJoin {
    type Dispatch = RunBranches<Cons<H, T>>;
}

/// The stage inherits its source's intake policy.
pub struct Inherit;
/// Stop intake on the graph token and drain accepted requests.
pub struct WatchCancellation;
/// Carry the draining predecessor's policy across an adapter.
pub struct Forward<P = ()>(PhantomData<fn() -> P>);
/// Use the same policy as `P`.
pub struct FromStage<P>(PhantomData<P>);

#[cgp_impl(Inherit)]
impl StreamLifecycle {
    type Lifecycle = Inherit;
    type Dispatch = CallHandler;
}
#[cgp_impl(WatchCancellation)]
impl StreamLifecycle {
    type Lifecycle = WatchCancellation;
    type Dispatch = CallHandler;
}
#[cgp_impl(Forward<P>)]
impl<P> StreamLifecycle {
    type Lifecycle = Forward<P>;
    type Dispatch = CallHandler;
}
#[cgp_impl(FromStage<P>)]
impl<P> StreamLifecycle
where
    P: StreamLifecycle<Self>,
{
    type Lifecycle = P::Lifecycle;
    type Dispatch = P::Dispatch;
}

delegate_components! { () { StreamLifecycleComponent: Inherit } }
delegate_components! { ReturnInput { StreamLifecycleComponent: Inherit } }
delegate_components! { <H> Promote<H> { StreamLifecycleComponent: Inherit } }
delegate_components! { <H> TryPromote<H> { StreamLifecycleComponent: Inherit } }
delegate_components! { <H> PromoteRef<H> { StreamLifecycleComponent: FromStage<H> } }
// Keep owns the input and invokes a borrowed predicate as one call.
#[cgp_impl(crate::Keep<H>)]
impl<H: StreamLifecycle<Self>> StreamLifecycle {
    type Lifecycle = H::Lifecycle;
    type Dispatch = CallHandler;
}
delegate_components! { super::DrainResults { StreamLifecycleComponent: WatchCancellation } }
delegate_components! { <P> ForwardResults<P> { StreamLifecycleComponent: Forward<P> } }
delegate_components! {
    <'a, A, C, J, P, G> PreparedMap<'a, A, C, J, P, G> {
        StreamLifecycleComponent: FromStage<P>
    }
}
delegate_components! {
    <'a, A, C, J, P> PreparedParallel<'a, A, C, J, P> {
        StreamLifecycleComponent: FromStage<P>
    }
}
delegate_components! {
    <P, A: HasErrorType, Driver> PreparedCancellation<P, A, Driver> {
        StreamLifecycleComponent: WatchCancellation
    }
}
delegate_components! { <P> PreparedSelection<P> { StreamLifecycleComponent: FromStage<P> } }
delegate_components! {
    <'a, A, P, C, E> PreparedQueue<'a, A, P, C, E> {
        StreamLifecycleComponent: Inherit
    }
}

// A graph job installs a stop at its source. Ordinary jobs retain the
// preceding stage's mode, including any result forwarding.
pub trait Combine<Other> {
    type Policy;
}
impl<Other> Combine<Other> for Inherit {
    type Policy = Other;
}
impl<Other> Combine<Other> for WatchCancellation {
    type Policy = WatchCancellation;
}

delegate_components! { Nil { StreamLifecycleComponent: Inherit } }
#[cgp_impl(crate::ParallelHandlers<Jobs, Select>)]
impl<Jobs, Select> StreamLifecycle
where
    Jobs: StreamLifecycle<Self>,
    Select: cgp::types::TypeProvider<Self, crate::ParallelHandlers<Jobs, Select>>,
    Select::Type: GroupDispatch<Jobs>,
{
    type Lifecycle = Jobs::Lifecycle;
    type Dispatch = <Select::Type as GroupDispatch<Jobs>>::Dispatch;
}
#[cgp_impl(Cons<Head, Tail>)]
impl<Head, Tail> StreamLifecycle
where
    Head: StreamLifecycle<Self>,
    Tail: StreamLifecycle<Self>,
    Head::Lifecycle: Combine<Tail::Lifecycle>,
{
    type Lifecycle = <Head::Lifecycle as Combine<Tail::Lifecycle>>::Policy;
    type Dispatch = CallHandler;
}
// A sequential handler can keep borrowed intermediates inside a single
// worker task. Split it only when a group needs its own observation point.
pub trait ObserveGroup {}
impl<Jobs> ObserveGroup for RunBranches<Jobs> {}
impl<A, B> ObserveGroup for RunPipe<A, B> {}
impl ObserveGroup for CallHandler<true> {}

pub trait PipeDispatch<A, B, Next> {
    type Dispatch;
}
impl<A, B> PipeDispatch<A, B, CallHandler> for CallHandler {
    type Dispatch = CallHandler;
}
impl<A, B, Next: ObserveGroup> PipeDispatch<A, B, Next> for CallHandler {
    type Dispatch = RunPipe<A, B>;
}
impl<A, B, First: ObserveGroup, Next> PipeDispatch<A, B, Next> for First {
    type Dispatch = RunPipe<A, B>;
}

// PipeHandlers delegates to its composed provider.
#[cgp_impl(ComposeHandlers<A, B>)]
impl<A, B> StreamLifecycle
where
    A: StreamLifecycle<Self>,
    B: StreamLifecycle<Self>,
    A::Lifecycle: Combine<B::Lifecycle>,
    A::Dispatch: PipeDispatch<A, B, B::Dispatch>,
{
    type Lifecycle = <A::Lifecycle as Combine<B::Lifecycle>>::Policy;
    type Dispatch = <A::Dispatch as PipeDispatch<A, B, B::Dispatch>>::Dispatch;
}

// Forwarding a result leaves intake with the preceding stage. A queue
// resolves both sides before separating their drivers at the FIFO.
pub trait Intake<App: HasErrorType> {
    type Policy;
    fn stop(app: &App) -> Option<Cancellation<App::Error>>;
}

impl<App: HasErrorType> Intake<App> for Inherit {
    type Policy = Inherit;
    fn stop(_: &App) -> Option<Cancellation<App::Error>> {
        None
    }
}

impl<App> Intake<App> for WatchCancellation
where
    App: HasField<Symbol!("cancel"), Value = CancellationToken> + CanRaiseError<Cancelled>,
{
    type Policy = WatchCancellation;
    fn stop(app: &App) -> Option<Cancellation<App::Error>> {
        Some(cancellation(app))
    }
}

impl<App: HasErrorType, P: StreamLifecycle<App>> Intake<App> for Forward<P>
where
    P::Lifecycle: Intake<App>,
{
    type Policy = <P::Lifecycle as Intake<App>>::Policy;
    fn stop(app: &App) -> Option<Cancellation<App::Error>> {
        P::Lifecycle::stop(app)
    }
}

pub(super) fn cancellation<App>(app: &App) -> Cancellation<App::Error>
where
    App: HasField<Symbol!("cancel"), Value = CancellationToken> + CanRaiseError<Cancelled>,
{
    let token = App::get_field(app, PhantomData::<Symbol!("cancel")>);
    (token.clone(), || App::raise_error(Cancelled))
}

pub trait Prepare<App, Stage, Driver = ()> {
    type Output;
    fn prepare(app: &App, stage: Stage) -> Self::Output;
}
impl<App, Stage, Driver> Prepare<App, Stage, Driver> for Inherit {
    type Output = Stage;
    fn prepare(_: &App, stage: Stage) -> Stage {
        stage
    }
}
impl<App, Stage, P> Prepare<App, Stage> for Forward<P> {
    type Output = ForwardResults<Stage>;
    fn prepare(_: &App, stage: Stage) -> Self::Output {
        ForwardResults(stage)
    }
}
impl<App, Stage, Driver> Prepare<App, Stage, Driver> for WatchCancellation
where
    App: HasField<Symbol!("cancel"), Value = CancellationToken> + CanRaiseError<Cancelled>,
{
    type Output = ForwardResults<PreparedCancellation<Stage, App, Driver>>;
    fn prepare(app: &App, stage: Stage) -> Self::Output {
        ForwardResults(PreparedCancellation {
            stage,
            driver: PhantomData,
            stop: cancellation(app),
        })
    }
}
pub type Policy<App, Job, Previous> = <<Job as StreamLifecycle<App>>::Lifecycle as Combine<
    <Previous as StreamLifecycle<App>>::Lifecycle,
>>::Policy;
