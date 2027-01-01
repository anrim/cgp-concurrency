//! Limit active jobs in one request and stop starting jobs on failure or cancellation.
use core::num::NonZeroUsize;
use core::sync::atomic::{AtomicBool, Ordering};

use async_lock::Semaphore;
use cgp::base::types::{Cons, Nil};
use cgp::field::traits::HasField;
use cgp::prelude::*;
use cgp_concurrency::runtime::{CancellationToken, Cancelled};

// A single job needs no max_parallelism field on the application.
pub(super) trait JobLimit<App> {
    fn limit(app: &App) -> NonZeroUsize;
}

impl<App> JobLimit<App> for Nil {
    fn limit(_: &App) -> NonZeroUsize {
        NonZeroUsize::MIN
    }
}

impl<App, Head, Tail> JobLimit<App> for Cons<Head, Tail>
where
    App: HasField<Symbol!("max_parallelism"), Value = NonZeroUsize>,
{
    fn limit(app: &App) -> NonZeroUsize {
        *App::get_field(app, PhantomData::<Symbol!("max_parallelism")>)
    }
}

pub struct Request<'a> {
    slots: Semaphore,
    token: &'a CancellationToken,
    failed: AtomicBool,
}

impl<'a> Request<'a> {
    pub(super) fn new(limit: NonZeroUsize, token: &'a CancellationToken) -> Self {
        Self {
            slots: Semaphore::new(limit.get()),
            token,
            failed: AtomicBool::new(false),
        }
    }

    // An earlier job failure still wins if cancellation arrives during drain.
    pub(super) fn finish<App: CanRaiseError<Cancelled>, Output>(
        &self,
        result: Result<Option<Output>, App::Error>,
    ) -> Result<Output, App::Error> {
        match result {
            Err(error) => Err(error),
            Ok(Some(output)) if !self.token.is_cancelled() => Ok(output),
            Ok(_) => Err(App::raise_error(Cancelled)),
        }
    }

    fn stopped(&self) -> bool {
        self.failed.load(Ordering::Relaxed) || self.token.is_cancelled()
    }

    pub(super) async fn dispatch<
        Input,
        Output,
        Error,
        F: Future<Output = Result<Output, Error>>,
    >(
        &self,
        inputs: impl Future<Output = Option<Input>>,
        call: impl FnOnce(Input) -> F,
    ) -> Result<Option<Output>, Error> {
        let Some(input) = inputs.await else {
            return Ok(None);
        };
        if self.stopped() {
            return Ok(None);
        }
        // Waiting for inputs costs no slot. A peer can fail or the caller
        // can cancel while this job waits for capacity.
        let _slot = self.slots.acquire().await;
        if self.stopped() {
            return Ok(None);
        }
        let result = call(input).await;
        // A peer may have failed while this job was running. Keep the
        // first error in its join branch until all started jobs finish.
        if self.stopped() {
            return Ok(None);
        }
        match result {
            Ok(output) => Ok(Some(output)),
            Err(error) => {
                self.failed.store(true, Ordering::Relaxed);
                Err(error)
            }
        }
    }
}
