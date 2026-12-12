extern crate cgp_core as cgp;

use core::pin::pin;
use std::cell::RefCell;

use cgp::prelude::*;
use cgp_handler::{
    Computer, ComputerComponent, Handler, HandlerComponent, PipeHandlers, PromoteRef,
};
use cgp_handler_extra::Validate;
use futures_lite::StreamExt;
use futures_lite::future::{block_on, yield_now};

struct Submit;

#[derive(Debug, PartialEq, Eq)]
struct Request {
    id: u64,
    path: String,
}

struct Denied(Request);

#[derive(Debug, PartialEq, Eq)]
enum Error {
    Unavailable,
    Forbidden(Request),
}

#[derive(Default)]
struct App {
    calls: RefCell<Vec<&'static str>>,
}

impl HasErrorType for App {
    type Error = Error;
}

impl CanRaiseError<Denied> for App {
    fn raise_error(Denied(request): Denied) -> Error {
        Error::Forbidden(request)
    }
}

#[cgp_impl(new Allowed)]
impl Handler<Submit, &Request> for App {
    type Output = bool;

    async fn handle(&self, _: PhantomData<Submit>, request: &Request) -> Result<bool, Error> {
        self.calls.borrow_mut().push("check");
        yield_now().await;
        match request.path.as_str() {
            "/public" => Ok(true),
            "/private" => Ok(false),
            _ => Err(Error::Unavailable),
        }
    }
}

#[cgp_impl(new Deny)]
impl Computer<Submit, Request> for App {
    type Output = Denied;

    fn compute(&self, _: PhantomData<Submit>, request: Request) -> Denied {
        self.calls.borrow_mut().push("deny");
        Denied(request)
    }
}

#[cgp_impl(new Process)]
impl Handler<Submit, Request> for App {
    type Output = Request;

    fn handle(
        &self,
        _: PhantomData<Submit>,
        request: Request,
    ) -> impl Future<Output = Result<Request, Error>> {
        self.calls.borrow_mut().push("process");
        core::future::ready(Ok(request))
    }
}

type Check = Validate<PromoteRef<Allowed>, Deny>;
type Pipeline = PipeHandlers<Product![Check, Process]>;

fn request(path: &str) -> Request {
    Request {
        id: 42,
        path: path.into(),
    }
}

#[test]
fn only_accepted_requests_reach_the_next_handler() {
    let app = App::default();
    let (send, requests) = async_channel::bounded(1);
    let mut results =
        pin!(requests.then(|item| Pipeline::handle(&app, PhantomData::<Submit>, item)));
    let mut submit = |path| {
        send.try_send(request(path)).unwrap();
        block_on(results.next()).expect("one result per request")
    };

    assert_eq!(submit("/public"), Ok(request("/public")));
    assert_eq!(app.calls.take(), ["check", "process"]);

    assert_eq!(
        submit("/private"),
        Err(Error::Forbidden(request("/private")))
    );
    assert_eq!(app.calls.take(), ["check", "deny"]);

    assert_eq!(submit("/unknown"), Err(Error::Unavailable));
    assert_eq!(app.calls.take(), ["check"]);

    // A failed request leaves the open pipeline available for the next caller.
    assert_eq!(submit("/public"), Ok(request("/public")));
    assert_eq!(app.calls.take(), ["check", "process"]);
    drop(send);
    assert_eq!(block_on(results.next()), None);
}
