//! Reuse a borrowed publication policy in two consumers that take ownership.
extern crate cgp_core as cgp;

use std::cell::{Cell, RefCell};

use cgp::prelude::*;
use cgp_concurrency::Keep;
use cgp_handler::{
    AsyncComputerRef, AsyncComputerRefComponent, ComputerRef, ComputerRefComponent, Handler,
    HandlerComponent, HandlerRef, HandlerRefComponent, Producer, ProducerComponent, PromoteRef,
    TryComputerRef, TryComputerRefComponent,
};
use cgp_handler_extra::borrowed::{Promote, PromoteAsync};
use cgp_handler_extra::{BranchHandlers, Case, MatchHandlers, Wildcard};
use futures_lite::future::block_on;

struct Submit;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Status {
    Draft,
    Approved,
    Featured,
    Pending,
    Invalid,
}

struct Article<'a> {
    id: usize,
    status: Status,
    drops: &'a Cell<usize>,
}

impl Drop for Article<'_> {
    fn drop(&mut self) {
        self.drops.set(self.drops.get() + 1);
    }
}

#[derive(Default)]
struct Site {
    calls: RefCell<Vec<&'static str>>,
}

impl HasErrorType for Site {
    type Error = &'static str;
}

impl Site {
    fn record<T>(&self, name: &'static str, value: T) -> T {
        self.calls.borrow_mut().push(name);
        value
    }

    #[track_caller]
    fn assert_calls(&self, policy: &[&str], next: Option<&str>) {
        let mut calls = self.calls.take();
        if let Some(action) = next {
            assert_eq!(calls.pop(), Some(action));
        }
        assert_eq!(calls, policy);
    }
}

#[cgp_impl(new IsDraft)]
impl ComputerRef<Submit, Article<'_>> for Site {
    type Output = bool;

    fn compute_ref(&self, _: PhantomData<Submit>, item: &Article<'_>) -> bool {
        self.record("draft?", item.status == Status::Draft)
    }
}

#[cgp_impl(new Approved)]
impl TryComputerRef<Submit, Article<'_>> for Site {
    type Output = bool;

    fn try_compute_ref(
        &self,
        _: PhantomData<Submit>,
        item: &Article<'_>,
    ) -> Result<bool, &'static str> {
        match self.record("approved?", item.status) {
            Status::Invalid => Err("invalid approval"),
            status => Ok(status == Status::Approved),
        }
    }
}

#[cgp_impl(new Featured)]
impl AsyncComputerRef<Submit, Article<'_>> for Site {
    type Output = bool;

    async fn compute_async_ref(&self, _: PhantomData<Submit>, item: &Article<'_>) -> bool {
        self.record("featured?", item.status == Status::Featured)
    }
}

#[cgp_impl(new DenyDraft)]
impl HandlerRef<Submit, Article<'_>> for Site {
    type Output = bool;

    async fn handle_ref(
        &self,
        _: PhantomData<Submit>,
        _: &Article<'_>,
    ) -> Result<bool, &'static str> {
        Ok(self.record("deny draft", false))
    }
}

#[cgp_impl(new Allow)]
impl AsyncComputerRef<Submit, Article<'_>> for Site {
    type Output = bool;

    async fn compute_async_ref(&self, _: PhantomData<Submit>, _: &Article<'_>) -> bool {
        self.record("allow", true)
    }
}

#[cgp_impl(new AllowFeature)]
impl Handler<Submit, &Article<'_>> for Site {
    type Output = bool;

    async fn handle(&self, _: PhantomData<Submit>, _: &Article<'_>) -> Result<bool, &'static str> {
        Ok(self.record("allow feature", true))
    }
}

#[cgp_impl(new Defer)]
impl Producer<Submit> for Site {
    type Output = bool;

    fn produce(&self, _: PhantomData<Submit>) -> bool {
        self.record("defer", false)
    }
}

type DefaultDecision = PromoteAsync<Promote<Promote<Defer>>>;
type Eligible = MatchHandlers<
    Product![
        Case<PromoteAsync<Promote<IsDraft>>, DenyDraft>,
        Case<PromoteAsync<Approved>, Promote<Allow>>,
        Case<Promote<Featured>, PromoteRef<AllowFeature>>,
        Wildcard<DefaultDecision>,
    ],
>;

struct Deliver<const PUBLISH: bool>;
type Publish = Deliver<true>;
type Review = Deliver<false>;

#[cgp_impl(Deliver<PUBLISH>)]
impl<const PUBLISH: bool> Handler<Submit, Article<'_>> for Site {
    type Output = usize;

    fn handle(
        &self,
        _: PhantomData<Submit>,
        item: Article<'_>,
    ) -> impl Future<Output = Result<usize, &'static str>> {
        self.calls
            .borrow_mut()
            .push(if PUBLISH { "publish" } else { "review" });
        async move { Ok(item.id) }
    }
}

pub fn main() {
    type Route = BranchHandlers<Eligible, Publish, Review>;
    type Recheck =
        MatchHandlers<Product![Case<Eligible, Promote<Allow>>, Wildcard<DefaultDecision>]>;

    let site = Site::default();
    let tag = PhantomData::<Submit>;
    for (id, (status, expected, policy)) in [
        (Status::Draft, Ok(false), &["draft?", "deny draft"][..]),
        (
            Status::Approved,
            Ok(true),
            &["draft?", "approved?", "allow"],
        ),
        (
            Status::Featured,
            Ok(true),
            &["draft?", "approved?", "featured?", "allow feature"],
        ),
        (
            Status::Pending,
            Ok(false),
            &["draft?", "approved?", "featured?", "defer"],
        ),
        (
            Status::Invalid,
            Err("invalid approval"),
            &["draft?", "approved?"],
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let drops = Cell::new(0);
        let fresh = || Article {
            id,
            status,
            drops: &drops,
        };
        let item = fresh();
        assert_eq!(block_on(Eligible::handle_ref(&site, tag, &item)), expected);
        site.assert_calls(policy, None);
        assert_eq!(drops.get(), 0);
        drop(item);
        assert_eq!(drops.replace(0), 1);

        let kept = block_on(Keep::<Eligible>::handle(&site, tag, fresh()));
        site.assert_calls(policy, None);
        assert_eq!(drops.get(), usize::from(expected != Ok(true)));
        let kept_id = kept.map(|item| item.map(|article| article.id));
        assert_eq!(kept_id, expected.map(|yes| yes.then_some(id)));
        assert_eq!(drops.replace(0), 1);

        let routed = block_on(Route::handle(&site, tag, fresh()));
        assert_eq!(routed, expected.map(|_| id));
        site.assert_calls(
            policy,
            expected
                .ok()
                .map(|yes| if yes { "publish" } else { "review" }),
        );
        assert_eq!(drops.replace(0), 1);

        assert_eq!(
            block_on(Recheck::handle_ref(&site, tag, &fresh())),
            expected
        );
        site.assert_calls(
            policy,
            expected.ok().map(|yes| if yes { "allow" } else { "defer" }),
        );
        assert_eq!(drops.get(), 1);
    }
}
