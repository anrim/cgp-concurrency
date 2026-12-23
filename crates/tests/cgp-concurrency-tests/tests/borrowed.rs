use cgp::prelude::*;
use cgp_concurrency::Keep;
use cgp_handler::{
    CanHandleRef, ComputerRef, Handler, HandlerRef, HandlerRefComponent, Producer, PromoteRef,
    TryComputer, TryComputerComponent, TryComputerRef, TryComputerRefComponent,
};
use cgp_handler_extra::BranchHandlers;
use cgp_handler_extra::borrowed::{Promote, PromoteAsync, TryPromote};
use futures_lite::future::block_on;

#[path = "borrowed/match_handlers.rs"]
mod match_handlers;

struct App;
struct Deploy;
struct Audit;
struct Document;
#[derive(Debug, PartialEq, Eq)]
struct Request(i8);

impl HasErrorType for App {
    type Error = &'static str;
}

#[cgp_impl(new Choices)]
impl TryComputerRef<Deploy, Request> for App {
    type Output = &'static str;

    fn try_compute_ref(
        &self,
        _: PhantomData<Deploy>,
        _: &Request,
    ) -> Result<Self::Output, &'static str> {
        Ok("borrowed")
    }
}

#[cgp_impl(Choices)]
impl TryComputer<Deploy, &Request> for App {
    type Output = &'static str;

    fn try_compute(
        &self,
        _: PhantomData<Deploy>,
        _: &Request,
    ) -> Result<Self::Output, &'static str> {
        Ok("by value")
    }
}

#[cgp_impl(Choices)]
impl<Code> HandlerRef<Code, Request> for App {
    type Output = &'static str;

    async fn handle_ref(
        &self,
        _: PhantomData<Code>,
        _: &Request,
    ) -> Result<Self::Output, &'static str> {
        Ok("direct")
    }
}

#[cgp_producer]
fn default_check() -> bool {
    false
}

type DefaultPolicy = PromoteAsync<Promote<Promote<DefaultCheck>>>;

delegate_components! {
    App {
        open HandlerRefComponent;

        @HandlerRefComponent.Deploy.Request: PromoteAsync<Choices>,
        @HandlerRefComponent.Audit.Request: Choices,
        @HandlerRefComponent.Deploy.Document: DefaultPolicy,
    }
}

check_components! {
    App {
        HandlerRefComponent: [(Deploy, Request), (Audit, Request), (Deploy, Document)],
    }
}

#[test]
fn explicit_wiring_selects_the_source_by_tag_and_input() {
    type Borrowed = PromoteRef<cgp_handler::PromoteAsync<PromoteRef<Choices>>>;
    type ByValue = PromoteRef<cgp_handler::PromoteAsync<Choices>>;
    fn require_send<T: Send>(value: T) -> T {
        value
    }

    let request = Request(1);
    let tag = PhantomData::<Deploy>;
    block_on(async {
        let selected = require_send(App.handle_ref(tag, &request)).await;
        assert_eq!(selected, Ok("borrowed"));
        assert_eq!(selected, Choices::try_compute_ref(&App, tag, &request));
        assert_eq!(selected, Borrowed::handle_ref(&App, tag, &request).await);
        let by_value = ByValue::handle_ref(&App, tag, &request).await;
        assert_eq!(by_value, Ok("by value"));
        assert_eq!(by_value, Choices::try_compute(&App, tag, &request));
        assert_eq!(Choices::handle_ref(&App, tag, &request).await, Ok("direct"));
        assert_eq!(
            App.handle_ref(PhantomData::<Audit>, &request).await,
            Ok("direct")
        );
        let default = DefaultCheck::produce(&App, tag);
        assert_eq!(
            Promote::<DefaultCheck>::compute_ref(&App, tag, &Document),
            default
        );
        assert_eq!(App.handle_ref(tag, &Document).await, Ok(default));
    });
}

#[cgp_computer]
fn visible(request: &Request) -> bool {
    request.0 > 0
}

#[cgp_computer]
async fn visible_async(request: &Request) -> bool {
    visible(request)
}

#[cgp_computer]
fn allowed(request: &Request) -> Result<bool, &'static str> {
    if request.0 < 0 {
        Err("denied")
    } else {
        Ok(visible(request))
    }
}

#[cgp_computer]
async fn allowed_async(request: &Request) -> Result<bool, &'static str> {
    allowed(request)
}

type Checked = PromoteAsync<TryPromote<Allowed>>;

#[test]
fn promotions_preserve_generated_computer_results() {
    type Plain = PromoteAsync<Promote<Visible>>;
    type PlainAsync = Promote<VisibleAsync>;
    type CheckedAsync = TryPromote<AllowedAsync>;

    let tag = PhantomData::<Deploy>;
    block_on(async {
        for request in [Request(1), Request(0), Request(-1)] {
            let plain = Ok(visible(&request));
            let checked = allowed(&request);

            assert_eq!(Visible::handle_ref(&App, tag, &request).await, plain);
            assert_eq!(Plain::handle_ref(&App, tag, &request).await, plain);
            assert_eq!(VisibleAsync::handle_ref(&App, tag, &request).await, plain);
            assert_eq!(PlainAsync::handle_ref(&App, tag, &request).await, plain);
            assert_eq!(Allowed::handle_ref(&App, tag, &request).await, checked);
            assert_eq!(Checked::handle_ref(&App, tag, &request).await, checked);
            assert_eq!(AllowedAsync::handle_ref(&App, tag, &request).await, checked);
            assert_eq!(CheckedAsync::handle_ref(&App, tag, &request).await, checked);
        }
    });
}

#[test]
fn keep_returns_the_accepted_request_or_the_policy_error() {
    let keep = |value| {
        block_on(Keep::<Checked>::handle(
            &App,
            PhantomData::<Deploy>,
            Request(value),
        ))
    };
    assert_eq!(keep(1), Ok(Some(Request(1))));
    assert_eq!(keep(0), Ok(None));
    assert_eq!(keep(-1), Err("denied"));
}

#[cgp_computer]
fn publish(_: Request) -> &'static str {
    "publish"
}

#[cgp_computer]
fn review(_: Request) -> &'static str {
    "review"
}

#[test]
fn branch_selects_an_arm_or_propagates_the_policy_error() {
    type Route = BranchHandlers<Checked, Publish, Review>;
    let route = |value| block_on(Route::handle(&App, PhantomData::<Deploy>, Request(value)));
    assert_eq!(route(1), Ok("publish"));
    assert_eq!(route(0), Ok("review"));
    assert_eq!(route(-1), Err("denied"));
}
