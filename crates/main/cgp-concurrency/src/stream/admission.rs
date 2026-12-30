//! Stop intake before dispatch and preserve outcomes already in flight.

use cgp::component::DelegateComponent;
use cgp::field::impls::UseField;
use cgp::field::traits::HasField;
use cgp::prelude::*;
use cgp_handler::Computer;
use futures_util::future::lazy;
use futures_util::{FutureExt, StreamExt};

use super::{AttachStream, Drain, Stream};
use crate::runtime::{CancellationToken, Cancelled};

/// Stop reading the source on cancellation. Downstream work can still drain.
pub struct UntilCancelled<'a>(pub &'a CancellationToken);

impl<S: Stream> AttachStream<S> for UntilCancelled<'_> {
    type Item = S::Item;

    fn attach(self, source: S) -> impl Stream<Item = S::Item> {
        source.take_until(self.0.cancelled())
    }
}

// Match the field provider on the impl. PipeHandlers delegates every key,
// so checking for a delegate alone would also intercept ordinary maps.
impl<Job, Limit, Mode, Tag> crate::Map<Job, Limit, Mode>
where
    Job: DelegateComponent<CancellationToken, Delegate = UseField<Tag>>,
{
    /// Map a handler that selects its cancellation field with `UseField`.
    /// Cancellation wakes an idle reader and leaves queued input unread.
    /// Keep polling to receive one outcome per admitted request.
    pub fn stream<'a, App, Code, S: Stream, Item>(
        app: &'a App,
        tag: PhantomData<Code>,
        source: S,
    ) -> impl Stream<Item = Item>
    where
        App: HasField<Tag, Value = CancellationToken>,
        Self: Computer<&'a App, Code, UntilCancelled<'a>, Output: AttachStream<S, Item = Item>>,
    {
        let token = App::get_field(app, PhantomData::<Tag>);
        let plan = Self::compute(&app, tag, UntilCancelled(token));
        lazy(move |_| plan.attach(source)).flatten_stream()
    }
}

/// Ordinary inputs can be interrupted. A draining input stops its own
/// intake and may still deliver an earlier failure during cancellation.
#[diagnostic::on_unimplemented(
    message = "cannot handle cancellation for this upstream stage",
    note = "use AttachStream<S> for interruptible reads or Drain<E> with the application's error type"
)]
pub trait OnCancel<App: HasErrorType, Item> {
    /// A map only needs cancellation support after a draining stage.
    fn token(app: &App) -> Option<&CancellationToken>;

    /// Return the terminal cause before passing an item to another handler.
    fn admit(token: Option<&CancellationToken>, item: Item) -> Result<Item, App::Error>;
}

impl<App: HasErrorType, Item> OnCancel<App, Item> for () {
    fn token(_: &App) -> Option<&CancellationToken> {
        None
    }

    fn admit(_: Option<&CancellationToken>, item: Item) -> Result<Item, App::Error> {
        Ok(item)
    }
}

impl<App, T, E, Prior> OnCancel<App, Result<T, E>> for Drain<E, Prior>
where
    App: HasErrorType<Error = E>
        + HasField<Symbol!("cancel"), Value = CancellationToken>
        + CanRaiseError<Cancelled>,
{
    fn token(app: &App) -> Option<&CancellationToken> {
        Some(App::get_field(app, PhantomData::<Symbol!("cancel")>))
    }

    fn admit(token: Option<&CancellationToken>, item: Result<T, E>) -> Result<Result<T, E>, E> {
        if token.is_some_and(CancellationToken::is_cancelled) {
            Err(item.err().unwrap_or_else(|| App::raise_error(Cancelled)))
        } else {
            Ok(item)
        }
    }
}
