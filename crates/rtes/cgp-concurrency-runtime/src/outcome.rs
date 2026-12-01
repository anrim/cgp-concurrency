#[cfg(feature = "std")]
use alloc::boxed::Box;
use alloc::string::String;
#[cfg(feature = "std")]
use core::any::Any;
use core::fmt;
use core::future::Future;

/// The terminal outcome of a spawned task or blocking submission.
#[derive(Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum TaskOutcome<T> {
    /// The task returned its output, including any application-level error.
    Completed(T),
    /// Work acknowledged cancellation, was aborted, or was cancelled before startup.
    Cancelled,
    /// The task unwound. String panic payloads retain their message.
    Panicked(Option<String>),
    /// The executor discarded accepted work before it produced an outcome.
    RuntimeFailure,
}

/// Why a task ended before returning an application value.
#[derive(Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum TaskFailure {
    /// Work acknowledged cancellation, was aborted, or was cancelled before startup.
    Cancelled,
    /// The task unwound, with its string panic message when available.
    Panicked(Option<String>),
    /// The executor discarded the task before it produced an outcome.
    RuntimeFailure,
}

impl fmt::Display for TaskFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Cancelled => f.write_str("task cancelled"),
            Self::Panicked(Some(message)) => write!(f, "task panicked: {message}"),
            Self::Panicked(None) => f.write_str("task panicked"),
            Self::RuntimeFailure => f.write_str("runtime discarded the task"),
        }
    }
}

impl core::error::Error for TaskFailure {}

#[cfg(feature = "std")]
type PanicPayload = Box<dyn Any + Send>;
#[cfg(not(feature = "std"))]
type PanicPayload = core::convert::Infallible;

/// A task operation's result, held until its separately owned resources have been released.
pub struct TaskResult<T>(Result<T, PanicPayload>);

impl<T> TaskResult<T> {
    /// Runs an operation, retaining its panic when unwinding is supported.
    pub fn capture(run: impl FnOnce() -> T) -> Self {
        #[cfg(feature = "std")]
        return Self(std::panic::catch_unwind(std::panic::AssertUnwindSafe(run)));
        #[cfg(not(feature = "std"))]
        Self(Ok(run()))
    }

    #[cfg(feature = "std")]
    fn after_cleanup(self, cleanup: impl FnOnce()) -> Self {
        match (self.0, TaskResult::capture(cleanup).0) {
            (Ok(value), Ok(())) => Self(Ok(value)),
            (Err(panic), secondary) => {
                discard(secondary);
                Self(Err(panic))
            }
            (Ok(value), Err(panic)) => {
                discard(value);
                Self(Err(panic))
            }
        }
    }

    /// Releases the remaining task state, then returns its value or resumes the first panic.
    pub fn finish(self, cleanup: impl FnOnce()) -> T {
        #[cfg(feature = "std")]
        match self.after_cleanup(cleanup).0 {
            Ok(value) => value,
            Err(panic) => std::panic::resume_unwind(panic),
        }
        #[cfg(not(feature = "std"))]
        {
            cleanup();
            let Ok(value) = self.0;
            value
        }
    }
}

impl<F: Future> TaskResult<F> {
    /// Drives the future and retains its output until cleanup.
    #[cfg(not(feature = "std"))]
    pub async fn run(self) -> TaskResult<F::Output> {
        let Ok(work) = self.0;
        TaskResult(Ok(work.await))
    }

    /// Drives a captured future. Construction, polling, and destruction unwind independently.
    #[cfg(feature = "std")]
    pub async fn run(self) -> TaskResult<F::Output> {
        use core::future::poll_fn;
        use core::pin::pin;
        use core::task::Poll;

        let future = match self.0 {
            Ok(work) => work,
            Err(panic) => return TaskResult(Err(panic)),
        };
        let mut work = pin!(Some(future));
        let outcome = poll_fn(|cx| {
            let future = work
                .as_mut()
                .as_pin_mut()
                .expect("work is present until cleanup");
            match TaskResult::capture(|| future.poll(cx)).0 {
                Ok(poll) => poll.map(|value| TaskResult(Ok(value))),
                Err(panic) => Poll::Ready(TaskResult(Err(panic))),
            }
        })
        .await;
        outcome.after_cleanup(|| work.set(None))
    }
}

/// Drives a nested future and releases it before returning its output. With unwinding
/// enabled, a poll panic takes precedence over a panic during destruction.
pub async fn await_with_cleanup<F: Future>(work: F) -> F::Output {
    TaskResult(Ok(work)).run().await.finish(|| {})
}

impl<T> TaskOutcome<T> {
    /// Returns the completed value, including any application error inside it.
    /// Cancellation, panic, and executor loss become task failures that callers can propagate with `?`.
    pub fn into_result(self) -> Result<T, TaskFailure> {
        match self {
            Self::Completed(value) => Ok(value),
            Self::Cancelled => Err(TaskFailure::Cancelled),
            Self::Panicked(message) => Err(TaskFailure::Panicked(message)),
            Self::RuntimeFailure => Err(TaskFailure::RuntimeFailure),
        }
    }

    /// Releases an unwanted outcome during cleanup. With `std` and unwinding enabled,
    /// contains a panic from destroying its value so other tasks can still be drained.
    pub fn discard(self) {
        discard(self);
    }
}

/// Drops one unused value during cleanup. With `std` and unwinding enabled, a panic
/// from its destructor is contained. Discard independent values separately.
pub fn discard<T>(value: T) {
    #[cfg(feature = "std")]
    {
        use std::panic::{AssertUnwindSafe, catch_unwind};

        if let Err(payload) = catch_unwind(AssertUnwindSafe(|| drop(value))) {
            panic_message(payload);
        }
    }
    #[cfg(not(feature = "std"))]
    drop(value);
}

#[cfg(feature = "std")]
impl<T> TaskOutcome<T> {
    /// Converts an observed unwind into a terminal outcome. Both native adapters enable `std`.
    pub fn from_panic(payload: Box<dyn Any + Send>) -> Self {
        Self::Panicked(panic_message(payload))
    }
}

/// Extracts a string message and contains unwinds from an opaque panic payload's destructor.
#[cfg(feature = "std")]
pub fn panic_message(payload: Box<dyn Any + Send>) -> Option<String> {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    let payload = match payload.downcast::<String>() {
        Ok(message) => return Some(*message),
        Err(payload) => payload,
    };
    if let Some(message) = payload.downcast_ref::<&str>() {
        return Some(String::from(*message));
    }
    if let Err(secondary) = catch_unwind(AssertUnwindSafe(|| drop(payload))) {
        // A destructor can panic with another destructor-bearing payload, indefinitely.
        // String payloads are safe to drop. Retain only an opaque secondary payload.
        if !secondary.is::<String>() && !secondary.is::<&str>() {
            core::mem::forget(secondary);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use alloc::rc::Rc;
    use core::future::{Future, poll_fn};
    use core::pin::pin;

    use futures_lite::future::{block_on, poll_once, yield_now};

    use super::{TaskFailure, TaskOutcome, TaskResult};

    #[test]
    fn into_result_preserves_application_errors_and_task_failures() {
        let application = Err::<(), _>("invalid job");
        assert_eq!(
            TaskOutcome::Completed(application).into_result(),
            Ok(application)
        );
        for (outcome, failure) in [
            (TaskOutcome::Cancelled, TaskFailure::Cancelled),
            (
                TaskOutcome::Panicked(Some("boom".into())),
                TaskFailure::Panicked(Some("boom".into())),
            ),
            (TaskOutcome::Panicked(None), TaskFailure::Panicked(None)),
            (TaskOutcome::RuntimeFailure, TaskFailure::RuntimeFailure),
        ] {
            assert_eq!(TaskOutcome::<()>::into_result(outcome), Err(failure));
        }
    }

    #[test]
    fn task_result_drops_finished_work_before_caller_cleanup() {
        let value = Rc::new(42);
        let held = Rc::clone(&value);
        let mut gate = pin!(yield_now());
        let work = poll_fn(move |cx| gate.as_mut().poll(cx).map(|()| *held));
        let mut run = pin!(TaskResult::capture(|| work).run());

        assert!(block_on(poll_once(run.as_mut())).is_none());
        assert_eq!(Rc::strong_count(&value), 2);
        let result = block_on(run.as_mut());
        let mut owners_at_cleanup = 0;
        let output = result.finish(|| owners_at_cleanup = Rc::strong_count(&value));
        assert_eq!(output, 42);
        assert_eq!(owners_at_cleanup, 1);
    }
}
