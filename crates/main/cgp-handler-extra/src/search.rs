use cgp::prelude::*;
use cgp_handler::{Handler, HandlerComponent, HandlerRef};

/// Move out the first matching item, or return `None` if the input runs out.
///
/// Supply a boolean [`HandlerRef`] or adapt a handler on `&T` with
/// [`PromoteRef`](cgp_handler::PromoteRef). The predicate borrows one item
/// at a time under the original tag. A match needs no clone. The first
/// predicate error stops the search. Pass a mutable iterator reference to
/// keep the unread tail after a match or error.
///
/// The same predicate works with [`Any`] and [`All`].
///
/// ```rust
#[doc = include_str!("../examples/search.rs")]
/// ```
pub struct Find<P>(PhantomData<P>);

#[cgp_impl(Find<P>)]
#[use_type(HasErrorType.Error)]
impl<P, Code, Items: IntoIterator> Handler<Code, Items>
where
    P: HandlerRef<Self, Code, Items::Item, Output = bool>,
{
    type Output = Option<Items::Item>;

    fn handle(
        &self,
        _: PhantomData<Code>,
        items: Items,
    ) -> impl Future<Output = Result<Self::Output, Error>> {
        first_with::<_, Code, P, _>(self, items, true)
    }
}

/// Return `true` at the first match or `false` on exhaustion, including empty input.
///
/// As in [`Find`], the predicate borrows each item in order. An earlier
/// predicate error stops the search. Later items remain unread.
pub struct Any<P>(PhantomData<P>);

#[cgp_impl(Any<P>)]
#[use_type(HasErrorType.Error)]
impl<P, Code, Items: IntoIterator> Handler<Code, Items>
where
    P: HandlerRef<Self, Code, Items::Item, Output = bool>,
{
    type Output = bool;

    #[expect(
        clippy::manual_async_fn,
        reason = "Construct the command marker at dispatch"
    )]
    fn handle(
        &self,
        _: PhantomData<Code>,
        items: Items,
    ) -> impl Future<Output = Result<bool, Error>> {
        async move {
            Ok(first_with::<_, Code, P, _>(self, items, true)
                .await?
                .is_some())
        }
    }
}

/// Return `false` at the first rejection or `true` on exhaustion, including empty input.
///
/// As in [`Find`], the predicate borrows each item in order. An earlier
/// predicate error stops the search. Later items remain unread.
pub struct All<P>(PhantomData<P>);

#[cgp_impl(All<P>)]
#[use_type(HasErrorType.Error)]
impl<P, Code, Items: IntoIterator> Handler<Code, Items>
where
    P: HandlerRef<Self, Code, Items::Item, Output = bool>,
{
    type Output = bool;

    #[expect(
        clippy::manual_async_fn,
        reason = "Construct the command marker at dispatch"
    )]
    fn handle(
        &self,
        _: PhantomData<Code>,
        items: Items,
    ) -> impl Future<Output = Result<bool, Error>> {
        async move {
            Ok(first_with::<_, Code, P, _>(self, items, false)
                .await?
                .is_none())
        }
    }
}

async fn first_with<App, Code, P, Items>(
    app: &App,
    items: Items,
    decision: bool,
) -> Result<Option<Items::Item>, App::Error>
where
    App: HasErrorType,
    Items: IntoIterator,
    P: HandlerRef<App, Code, Items::Item, Output = bool>,
{
    for item in items {
        if P::handle_ref(app, PhantomData::<Code>, &item).await? == decision {
            return Ok(Some(item));
        }
    }
    Ok(None)
}
