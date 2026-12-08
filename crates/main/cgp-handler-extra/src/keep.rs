use cgp::prelude::*;
use cgp_handler::{Handler, HandlerComponent, HandlerRef};

/// Keep one owned item if a borrowed predicate accepts it.
///
/// `P` receives the original tag and may borrow the item across an await.
/// A match moves the item into `Ok(Some(item))` without cloning it.
/// Rejection returns `Ok(None)` and a predicate error passes through unchanged.
pub struct Keep<P>(PhantomData<P>);

#[cgp_impl(Keep<P>)]
#[use_type(HasErrorType.Error)]
impl<P, Code, T> Handler<Code, T>
where
    P: HandlerRef<Self, Code, T, Output = bool>,
{
    type Output = Option<T>;

    #[expect(
        clippy::manual_async_fn,
        reason = "Construct the tag at dispatch so only the predicate can retain it"
    )]
    fn handle(
        &self,
        _: PhantomData<Code>,
        item: T,
    ) -> impl Future<Output = Result<Option<T>, Error>> {
        async move {
            let keep = P::handle_ref(self, PhantomData::<Code>, &item).await?;
            Ok(keep.then_some(item))
        }
    }
}
