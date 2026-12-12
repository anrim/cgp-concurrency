use core::pin::pin;

use cgp::prelude::*;
use cgp_handler::{Handler, HandlerComponent, HandlerRef};
use futures_lite::StreamExt;

use crate::stream::{PipelineInput, Stream, cooperative_reads};

/// Move out the first matching item, or return `None` if the input runs out.
///
/// Supply a boolean [`HandlerRef`] or adapt a handler on `&T` with
/// [`PromoteRef`](cgp_handler::PromoteRef). The predicate borrows one item
/// at a time under the original tag. A match needs no clone. The first
/// predicate error stops the search. Pass a native stream to [`Self::find_stream`],
/// or wire [`crate::stream::Find`] and pass the source to the handler pipe. Borrow the pinned source
/// to resume at the next unread item. Iterable handlers use the same search.
///
/// The same predicate works with [`Any`] and [`All`].
///
/// ```rust
#[doc = include_str!("../examples/search.rs")]
/// ```
pub struct Find<P, Mode = ()>(PhantomData<(P, Mode)>);

impl<P, Mode> Find<P, Mode> {
    /// Search a native stream in order. A decision or predicate error returns immediately,
    /// including on an open feed. A pinned borrow leaves the remaining items with the caller.
    pub fn find_stream<App, Code, S: Stream>(
        app: &App,
        _: PhantomData<Code>,
        source: S,
    ) -> impl Future<Output = Result<Option<S::Item>, App::Error>>
    where
        App: HasErrorType,
        P: HandlerRef<App, Code, S::Item, Output = bool>,
    {
        first_with::<App, Code, P, S>(app, source, true)
    }
}

#[cgp_impl(Find<P, Mode>)]
#[use_type(HasErrorType.Error)]
impl<P, Mode, Code, T, Inputs: PipelineInput<Mode, Item = T>> Handler<Code, Inputs>
where
    P: HandlerRef<Self, Code, T, Output = bool>,
{
    type Output = Option<T>;

    #[expect(clippy::manual_async_fn, reason = "Construct the tag at dispatch")]
    fn handle(
        &self,
        _: PhantomData<Code>,
        inputs: Inputs,
    ) -> impl Future<Output = Result<Option<T>, Error>> {
        async move { Find::<P>::find_stream(self, PhantomData::<Code>, inputs.into_items()).await }
    }
}

/// Return `true` at the first match or `false` on exhaustion, including empty input.
///
/// Use [`Self::any_stream`] on a native stream, or wire [`crate::stream::Any`] in a handler pipe. As in [`Find`], the predicate borrows each item in order.
/// A decision or error leaves later items unread.
pub struct Any<P, Mode = ()>(PhantomData<(P, Mode)>);

impl<P, Mode> Any<P, Mode> {
    /// Search a native stream in order. A decision or predicate error returns immediately,
    /// including on an open feed. A pinned borrow leaves the remaining items with the caller.
    #[expect(clippy::manual_async_fn, reason = "Construct the tag at dispatch")]
    pub fn any_stream<App, Code, S: Stream>(
        app: &App,
        _: PhantomData<Code>,
        source: S,
    ) -> impl Future<Output = Result<bool, App::Error>>
    where
        App: HasErrorType,
        P: HandlerRef<App, Code, S::Item, Output = bool>,
    {
        async move {
            Ok(first_with::<App, Code, P, S>(app, source, true)
                .await?
                .is_some())
        }
    }
}

#[cgp_impl(Any<P, Mode>)]
#[use_type(HasErrorType.Error)]
impl<P, Mode, Code, T, Inputs: PipelineInput<Mode, Item = T>> Handler<Code, Inputs>
where
    P: HandlerRef<Self, Code, T, Output = bool>,
{
    type Output = bool;

    #[expect(clippy::manual_async_fn, reason = "Construct the tag at dispatch")]
    fn handle(
        &self,
        _: PhantomData<Code>,
        inputs: Inputs,
    ) -> impl Future<Output = Result<bool, Error>> {
        async move { Any::<P>::any_stream(self, PhantomData::<Code>, inputs.into_items()).await }
    }
}

/// Return `false` at the first rejection or `true` on exhaustion, including empty input.
///
/// Use [`Self::all_stream`] on a native stream, or wire [`crate::stream::All`] in a handler pipe. As in [`Find`], the predicate borrows each item in order.
/// A decision or error leaves later items unread.
pub struct All<P, Mode = ()>(PhantomData<(P, Mode)>);

impl<P, Mode> All<P, Mode> {
    /// Search a native stream in order. A decision or predicate error returns immediately,
    /// including on an open feed. A pinned borrow leaves the remaining items with the caller.
    #[expect(clippy::manual_async_fn, reason = "Construct the tag at dispatch")]
    pub fn all_stream<App, Code, S: Stream>(
        app: &App,
        _: PhantomData<Code>,
        source: S,
    ) -> impl Future<Output = Result<bool, App::Error>>
    where
        App: HasErrorType,
        P: HandlerRef<App, Code, S::Item, Output = bool>,
    {
        async move {
            Ok(first_with::<App, Code, P, S>(app, source, false)
                .await?
                .is_none())
        }
    }
}

#[cgp_impl(All<P, Mode>)]
#[use_type(HasErrorType.Error)]
impl<P, Mode, Code, T, Inputs: PipelineInput<Mode, Item = T>> Handler<Code, Inputs>
where
    P: HandlerRef<Self, Code, T, Output = bool>,
{
    type Output = bool;

    #[expect(clippy::manual_async_fn, reason = "Construct the tag at dispatch")]
    fn handle(
        &self,
        _: PhantomData<Code>,
        inputs: Inputs,
    ) -> impl Future<Output = Result<bool, Error>> {
        async move { All::<P>::all_stream(self, PhantomData::<Code>, inputs.into_items()).await }
    }
}

async fn first_with<App, Code, P, S>(
    app: &App,
    source: S,
    decision: bool,
) -> Result<Option<S::Item>, App::Error>
where
    App: HasErrorType,
    S: Stream,
    P: HandlerRef<App, Code, S::Item, Output = bool>,
{
    let mut source = pin!(source);
    let mut items = cooperative_reads(source.as_mut());
    while let Some(item) = items.next().await {
        if P::handle_ref(app, PhantomData::<Code>, &item).await? == decision {
            return Ok(Some(item));
        }
    }
    Ok(None)
}
