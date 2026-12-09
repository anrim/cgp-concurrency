use core::pin::Pin;
use core::task::{Context, Poll};

use cgp::base::types::{Cons, Nil};
use futures_util::future::{MaybeDone, maybe_done};
use pin_project_lite::pin_project;

// The tail contains only its branch slots. Assemble the product once, after all are ready.
pub(crate) trait BranchList {
    type Output;

    fn poll_all(self: Pin<&mut Self>, cx: &mut Context<'_>) -> bool;
    fn take_outputs(self: Pin<&mut Self>) -> Self::Output;
}

pin_project! {
    pub struct JoinBranches<B> {
        #[pin]
        branches: B,
    }
}

impl<B> JoinBranches<B> {
    pub(crate) fn new(branches: B) -> Self {
        Self { branches }
    }
}

impl<B: BranchList<Output = Outputs>, Outputs> Future for JoinBranches<B> {
    type Output = Outputs;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut branches = self.project().branches;
        if branches.as_mut().poll_all(cx) {
            Poll::Ready(branches.take_outputs())
        } else {
            Poll::Pending
        }
    }
}

impl BranchList for Nil {
    type Output = Nil;

    fn poll_all(self: Pin<&mut Self>, _: &mut Context<'_>) -> bool {
        true
    }

    fn take_outputs(self: Pin<&mut Self>) -> Nil {
        Nil
    }
}

pin_project! {
    pub struct Branches<Head: Future, Tail> {
        #[pin]
        head: MaybeDone<Head>,
        #[pin]
        tail: Tail,
    }
}

impl<Head: Future, Tail> Branches<Head, Tail> {
    pub(crate) fn new(head: Head, tail: Tail) -> Self {
        Self {
            head: maybe_done(head),
            tail,
        }
    }
}

impl<Head: Future, Tail: BranchList> BranchList for Branches<Head, Tail> {
    type Output = Cons<Head::Output, Tail::Output>;

    fn poll_all(self: Pin<&mut Self>, cx: &mut Context<'_>) -> bool {
        let branches = self.project();
        let head_ready = branches.head.poll(cx).is_ready();
        let tail_ready = branches.tail.poll_all(cx);
        head_ready && tail_ready
    }

    fn take_outputs(self: Pin<&mut Self>) -> Self::Output {
        let branches = self.project();
        let head = branches.head.take_output().expect("all branches are ready");
        Cons(head, branches.tail.take_outputs())
    }
}

// A fork owns a completed task outcome until the entire product is handed to the caller.
pin_project! {
    pub struct TaskBranches<Head: Future, Tail> {
        #[pin]
        inner: Branches<Head, Tail>,
    }

    impl<Head: Future, Tail> PinnedDrop for TaskBranches<Head, Tail> {
        fn drop(this: Pin<&mut Self>) {
            if let Some(outcome) = this.project().inner.project().head.take_output() {
                crate::runtime::discard(outcome);
            }
        }
    }
}

impl<Head: Future, Tail> TaskBranches<Head, Tail> {
    pub(crate) fn new(head: Head, tail: Tail) -> Self {
        Self {
            inner: Branches::new(head, tail),
        }
    }
}

impl<Head: Future, Tail: BranchList> BranchList for TaskBranches<Head, Tail> {
    type Output = Cons<Head::Output, Tail::Output>;

    fn poll_all(self: Pin<&mut Self>, cx: &mut Context<'_>) -> bool {
        self.project().inner.poll_all(cx)
    }

    fn take_outputs(self: Pin<&mut Self>) -> Self::Output {
        self.project().inner.take_outputs()
    }
}
