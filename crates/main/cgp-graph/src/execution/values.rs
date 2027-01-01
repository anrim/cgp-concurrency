//! Move the request to its roots and pass each intermediate value to its consumer.
use core::future::{Ready, ready};
use core::marker::PhantomData;
use core::pin::Pin;
use core::task::{Context, Poll};

use async_channel::{Receiver, Sender, bounded};
use cgp::base::types::{Cons, Nil};
use futures_util::future::{Join as Joined, Map, join};
use futures_util::{FutureExt, Stream};

use crate::handlers::inputs::{Join, Moved, Single, Unused};
use crate::topology::{Here, There};

// The graph identifies inputs by position. Moving a result leaves () in
// its place so later jobs can still find their inputs.
pub trait PullOne<Path> {
    type Value;
    type Rest;
    type Read: Future<Output = Option<Self::Value>>;
    fn pull_one(self) -> (Self::Read, Self::Rest);
}

pin_project_lite::pin_project! {
    pub struct ReadSlot<Value> {
        #[pin]
        input: Receiver<Option<Value>>,
    }
}

impl<Value> Future for ReadSlot<Value> {
    type Output = Option<Value>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project()
            .input
            .poll_next(cx)
            .map(|value| value.expect("attached producer"))
    }
}

impl<Value, Rest> PullOne<Here> for Cons<Receiver<Option<Value>>, Rest> {
    type Value = Value;
    type Rest = Cons<(), Rest>;
    type Read = ReadSlot<Value>;

    fn pull_one(self) -> (Self::Read, Self::Rest) {
        (ReadSlot { input: self.0 }, Cons((), self.1))
    }
}

impl<Head, Tail: PullOne<Path>, Path> PullOne<There<Path>> for Cons<Head, Tail> {
    type Value = Tail::Value;
    type Rest = Cons<Head, Tail::Rest>;
    type Read = Tail::Read;

    fn pull_one(self) -> (Self::Read, Self::Rest) {
        let (value, rest) = self.1.pull_one();
        (value, Cons(self.0, rest))
    }
}

// Give the original request to the last root so a single root needs no Clone.
pub struct Roots<Input, Uses>(Input, PhantomData<fn() -> Uses>);

impl<Input, Uses> Roots<Input, Uses> {
    pub(super) fn new(input: Input) -> Self {
        Self(input, PhantomData)
    }
}

impl<Input> PullOne<Here> for Roots<Input, Moved<Unused>> {
    type Value = Input;
    type Rest = Nil;
    type Read = Ready<Option<Input>>;

    fn pull_one(self) -> (Self::Read, Nil) {
        (ready(Some(self.0)), Nil)
    }
}

impl<Input: Clone, N> PullOne<Here> for Roots<Input, Moved<Moved<N>>> {
    type Value = Input;
    type Rest = Roots<Input, Moved<N>>;
    type Read = Ready<Option<Input>>;

    fn pull_one(self) -> (Self::Read, Self::Rest) {
        (ready(Some(self.0.clone())), Roots(self.0, PhantomData))
    }
}

// Name the pending reads so worker branches can check Send on the exact
// inputs in flight. Inline and local branches can still borrow their inputs.
pub trait Pull<Input, Path> {
    type Rest;
    type Read: Future<Output = Option<Input>>;
    fn pull(self) -> (Self::Read, Self::Rest);
}

impl<S: PullOne<Path, Value = Input>, Input, Path> Pull<Input, Single<Path>> for S {
    type Rest = S::Rest;
    type Read = S::Read;
    fn pull(self) -> (Self::Read, Self::Rest) {
        self.pull_one()
    }
}

impl<S> Pull<Nil, Join<Nil>> for S {
    type Rest = S;
    type Read = Ready<Option<Nil>>;
    fn pull(self) -> (Self::Read, S) {
        (ready(Some(Nil)), self)
    }
}

impl<S, Head, Rest, Path, Tail> Pull<Cons<Head, Rest>, Join<Cons<Path, Tail>>> for S
where
    S: PullOne<Path, Value = Head>,
    S::Rest: Pull<Rest, Join<Tail>>,
{
    type Rest = <S::Rest as Pull<Rest, Join<Tail>>>::Rest;
    type Read = Map<
        Joined<S::Read, <S::Rest as Pull<Rest, Join<Tail>>>::Read>,
        fn((Option<Head>, Option<Rest>)) -> Option<Cons<Head, Rest>>,
    >;

    fn pull(self) -> (Self::Read, Self::Rest) {
        let (head, rest) = self.pull_one();
        let (tail, rest) = rest.pull();
        // Drain both sides, even on failure, before the next request.
        (
            join(head, tail).map(|(head, tail)| Some(Cons(head?, tail?))),
            rest,
        )
    }
}

// A producer sends one message per request. None tells its consumer to
// skip this request. Jobs with no consumer need no channel.
pub trait Store<Value> {
    type Slot: Clone;
    fn connect() -> (Self::Slot, Option<Sender<Option<Value>>>);
}

impl<Value> Store<Value> for Unused {
    type Slot = ();
    fn connect() -> ((), Option<Sender<Option<Value>>>) {
        ((), None)
    }
}

impl<Value> Store<Value> for Moved<Unused> {
    type Slot = Receiver<Option<Value>>;
    fn connect() -> (Self::Slot, Option<Sender<Option<Value>>>) {
        let (send, receive) = bounded(1);
        (receive, Some(send))
    }
}

// Notify the consumer even when the producer fails or skips this request.
pub(super) async fn handoff<Value, Error>(
    job: impl Future<Output = Result<Option<Value>, Error>>,
    publish: &Option<Sender<Option<Value>>>,
) -> Result<(), Error> {
    let (value, status) = match job.await {
        Ok(value) => (value, Ok(())),
        Err(error) => (None, Err(error)),
    };
    if let Some(sender) = publish {
        assert!(sender.try_send(value).is_ok(), "one handoff per request");
    }
    status
}
