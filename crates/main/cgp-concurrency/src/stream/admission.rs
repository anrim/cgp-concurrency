//! Decide whether a pulled item may start a handler.

use cgp::field::traits::HasField;
use cgp::prelude::*;

use super::Drain;
use crate::runtime::{CancellationToken, Cancelled};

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
