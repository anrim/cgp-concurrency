//! Adapt a borrowed check or an input-independent default to another CGP interface.
//!
//! The target method selects the source interface. Each call invokes the source
//! once with the original context and code tag. Checks also receive the original
//! input reference. Producers ignore the input. Async calls start on first poll.
//! Dropping a pending call drops its inner future and releases the borrow.
//! The adapters run inline without allocating or spawning. They add no `Clone`,
//! `Send`, `Sync` or `'static` bounds. As with [`PromoteRef`], a future may retain
//! the tag, so check the entire future for `Send` before moving it to a worker.
//!
//! ```rust
#![doc = include_str!("../examples/borrowed.rs")]
//! ```

use cgp::prelude::*;
use cgp_handler::{
    AsyncComputerRefComponent, ComputerRefComponent, HandlerRefComponent, PromoteRef,
    TryComputerRefComponent,
};

/// Use a `Producer` as a `ComputerRef` that ignores the input, or wrap a
/// `ComputerRef` or `AsyncComputerRef` output in `Ok` for `TryComputerRef`
/// or `HandlerRef` respectively. Even an error value becomes `Ok(Err(e))`.
/// Use [`TryPromote`] to propagate it instead.
pub struct Promote<P>(PhantomData<P>);

delegate_components! {
    <P> Promote<P> {
        ComputerRefComponent: PromoteRef<cgp_handler::Promote<P>>,
        [TryComputerRefComponent, HandlerRefComponent]:
            PromoteRef<cgp_handler::Promote<PromoteRef<P>>>,
    }
}

/// Await a `ComputerRef` as an `AsyncComputerRef` or a `TryComputerRef`
/// as a `HandlerRef`, preserving the output and any error.
pub struct PromoteAsync<P>(PhantomData<P>);

delegate_components! {
    <P> PromoteAsync<P> {
        [AsyncComputerRefComponent, HandlerRefComponent]:
            PromoteRef<cgp_handler::PromoteAsync<PromoteRef<P>>>,
    }
}

/// Propagate a `Result<T, App::Error>` from `ComputerRef` or `AsyncComputerRef`
/// through `TryComputerRef` or `HandlerRef`. In the reverse direction, expose
/// the entire result as data so the caller can inspect an error and recover.
///
/// A plain value has no error to propagate.
///
/// ```compile_fail,E0599
/// extern crate cgp_core as cgp;
/// use cgp::prelude::*;
/// use cgp_handler::{ComputerRef, ComputerRefComponent, TryComputerRef};
/// use cgp_handler_extra::borrowed::TryPromote;
/// struct App;
/// impl HasErrorType for App { type Error = (); }
/// #[cgp_impl(new Plain)]
/// impl ComputerRef<(), bool> for App {
///     type Output = bool;
///     fn compute_ref(&self, _: PhantomData<()>, value: &bool) -> bool { *value }
/// }
/// let _ = TryPromote::<Plain>::try_compute_ref(&App, PhantomData, &false);
/// ```
///
/// Propagation requires the context's exact error type.
///
/// ```compile_fail,E0599
/// extern crate cgp_core as cgp;
/// use cgp::prelude::*;
/// use cgp_handler::{AsyncComputerRef, AsyncComputerRefComponent, HandlerRef};
/// use cgp_handler_extra::borrowed::TryPromote;
/// struct App;
/// impl HasErrorType for App { type Error = (); }
/// #[cgp_impl(new OtherError)]
/// impl AsyncComputerRef<(), bool> for App {
///     type Output = Result<bool, u8>;
///     async fn compute_async_ref(&self, _: PhantomData<()>, _: &bool) -> Self::Output { Err(1) }
/// }
/// drop(TryPromote::<OtherError>::handle_ref(&App, PhantomData, &false));
/// ```
pub struct TryPromote<P>(PhantomData<P>);

delegate_components! {
    <P> TryPromote<P> {
        [ComputerRefComponent, TryComputerRefComponent, AsyncComputerRefComponent, HandlerRefComponent]:
            PromoteRef<cgp_handler::TryPromote<PromoteRef<P>>>,
    }
}
