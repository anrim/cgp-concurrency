extern crate cgp_core as cgp;

use std::cell::Cell;

use cgp::prelude::*;
use cgp_handler::{CanHandleRef, HandlerRef, HandlerRefComponent};
use cgp_handler_extra::{Case, MatchHandlers, Wildcard};
use futures_lite::future::block_on;

struct Deploy;
struct Request(String);

#[derive(Default)]
struct Gateway {
    rollback: bool,
    green_offline: bool,
    preview_checks: Cell<usize>,
    defaults: Cell<usize>,
}

impl HasErrorType for Gateway {
    type Error = &'static str;
}

#[cgp_impl(new Rollback)]
impl HandlerRef<Deploy, Request> for Gateway {
    type Output = bool;

    async fn handle_ref(&self, _: PhantomData<Deploy>, _: &Request) -> Result<bool, &'static str> {
        Ok(self.rollback)
    }
}

#[cgp_impl(new Preview)]
impl HandlerRef<Deploy, Request> for Gateway {
    type Output = bool;

    async fn handle_ref(
        &self,
        _: PhantomData<Deploy>,
        request: &Request,
    ) -> Result<bool, &'static str> {
        self.preview_checks.set(self.preview_checks.get() + 1);
        match request.0.as_str() {
            "" => Err("missing path"),
            path => Ok(path == "/preview"),
        }
    }
}

struct Blue<const DEFAULT: bool>;

#[cgp_impl(Blue<DEFAULT>)]
impl<const DEFAULT: bool> HandlerRef<Deploy, Request> for Gateway {
    type Output = &'static str;

    async fn handle_ref(
        &self,
        _: PhantomData<Deploy>,
        _: &Request,
    ) -> Result<Self::Output, &'static str> {
        if DEFAULT {
            self.defaults.set(self.defaults.get() + 1);
        }
        Ok("Blue")
    }
}

#[cgp_impl(new SelectGreen)]
impl HandlerRef<Deploy, Request> for Gateway {
    type Output = &'static str;

    async fn handle_ref(
        &self,
        _: PhantomData<Deploy>,
        _: &Request,
    ) -> Result<Self::Output, &'static str> {
        if self.green_offline {
            Err("green offline")
        } else {
            Ok("Green")
        }
    }
}

type SelectRollback = Blue<false>;
type DefaultBlue = Blue<true>;
type OrderedRollout = MatchHandlers<
    Product![
        Case<Rollback, SelectRollback>,
        Case<Preview, SelectGreen>,
        Wildcard<DefaultBlue>,
    ],
>;

delegate_and_check_components! {
    Gateway {
        #[check_params((Deploy, Request))]
        HandlerRefComponent: OrderedRollout,
    }
}

pub fn main() {
    let mut app = Gateway::default();
    let mut request = Request(String::new());
    let tag = PhantomData::<Deploy>;
    for (rollback, path) in [(true, "/preview"), (false, "/preview"), (false, "/")] {
        app.rollback = rollback;
        request.0 = path.into();
        let expected = match request.0.as_str() {
            _ if app.rollback => "Blue",
            "/preview" => "Green",
            _ => "Blue",
        };
        assert_eq!(block_on(app.handle_ref(tag, &request)), Ok(expected));
        if rollback {
            assert_eq!(app.preview_checks.get(), 0);
        }
    }
    assert_eq!(app.preview_checks.get(), 2);
    assert_eq!(app.defaults.get(), 1);

    request.0.clear();
    assert_eq!(block_on(app.handle_ref(tag, &request)), Err("missing path"));
    request.0.push_str("/preview");
    app.green_offline = true;
    assert_eq!(
        block_on(app.handle_ref(tag, &request)),
        Err("green offline")
    );
    assert_eq!(app.defaults.get(), 1);
    app.green_offline = false;
    assert_eq!(block_on(app.handle_ref(tag, &request)), Ok("Green"));
}
