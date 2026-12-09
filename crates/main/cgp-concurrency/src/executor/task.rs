use cgp::prelude::*;
use cgp_handler::Handler;

use crate::SendHandler;
use crate::runtime::{TaskResult, discard};

// An unclaimed value is released by its own cleanup operation, including before first poll.
pub(crate) struct Guard<T, D: FnOnce(T)>(Option<(T, D)>);

impl<T, D: FnOnce(T)> Guard<T, D> {
    pub(crate) fn new(value: T, dispose: D) -> Self {
        Self(Some((value, dispose)))
    }

    fn get(&self) -> &T {
        &self.0.as_ref().expect("guard owns its value").0
    }

    pub(crate) fn take(mut self) -> T {
        self.0.take().expect("guard owns its value").0
    }
}

impl<T, D: FnOnce(T)> Drop for Guard<T, D> {
    fn drop(&mut self) {
        if let Some((value, dispose)) = self.0.take() {
            dispose(value);
        }
    }
}

pub(crate) fn local_handler_task<H, Code, Child, Input>(
    child: impl core::borrow::Borrow<Child> + 'static,
    input: Input,
) -> impl Future<Output = Result<H::Output, Child::Error>> + 'static
where
    H: Handler<Child, Code, Input>,
    Child: HasErrorType + 'static,
    Input: 'static,
{
    let child = Guard::new(child, discard);
    let input = Guard::new(input, discard);
    async move {
        let work =
            TaskResult::capture(|| H::handle(child.get().borrow(), PhantomData, input.take()));
        work.run().await.finish(|| drop(child.take()))
    }
}

pub(crate) fn worker_handler_task<H, Code, Child, Input>(
    child: impl core::borrow::Borrow<Child> + 'static,
    input: Input,
) -> impl Future<Output = Result<H::Output, Child::Error>> + 'static
where
    H: SendHandler<Child, Code, Input>,
    Child: HasErrorType + 'static,
    Input: 'static,
{
    let child = Guard::new(child, discard);
    let input = Guard::new(input, discard);
    async move {
        // Construct the tag on the worker so only the child and input cross threads.
        let work =
            TaskResult::capture(|| H::handle_send(child.get().borrow(), PhantomData, input.take()));
        work.run().await.finish(|| drop(child.take()))
    }
}
