extern crate cgp_core as cgp;

use std::cell::Cell;

use cgp::prelude::*;
use cgp_handler::{
    ComputerRef, HandlerRef, Producer, ProducerComponent, TryComputerRef, TryComputerRefComponent,
};
use cgp_handler_extra::borrowed::{Promote, PromoteAsync, TryPromote};
use futures_lite::future::block_on;

struct Deploy;
struct Request {
    path: String,
}
struct Gateway {
    defaults: Cell<usize>,
}

impl HasErrorType for Gateway {
    type Error = &'static str;
}

#[cgp_impl(new CheckDeployment)]
impl TryComputerRef<Deploy, Request> for Gateway {
    type Output = &'static str;

    fn try_compute_ref(
        &self,
        _: PhantomData<Deploy>,
        request: &Request,
    ) -> Result<Self::Output, &'static str> {
        match request.path.as_str() {
            "/preview" => Ok("Green"),
            "" => Err("missing path"),
            _ => Ok("Blue"),
        }
    }
}

#[cgp_impl(new DefaultDeployment)]
impl Producer<Deploy> for Gateway {
    type Output = &'static str;

    fn produce(&self, _: PhantomData<Deploy>) -> Self::Output {
        self.defaults.set(self.defaults.get() + 1);
        "Blue"
    }
}

pub fn main() {
    type Policy = PromoteAsync<CheckDeployment>;
    type Inspect = TryPromote<CheckDeployment>;
    type DefaultRoute = Promote<DefaultDeployment>;

    let app = Gateway {
        defaults: Cell::new(0),
    };
    let tag = PhantomData::<Deploy>;
    let mut request = Request {
        path: "/preview".into(),
    };

    let direct = CheckDeployment::try_compute_ref(&app, tag, &request);
    assert_eq!(direct, Ok("Green"));
    assert_eq!(block_on(Policy::handle_ref(&app, tag, &request)), direct);

    request.path.clear();
    assert_eq!(
        block_on(Policy::handle_ref(&app, tag, &request)),
        Err("missing path")
    );
    assert_eq!(app.defaults.get(), 0);

    let destination = Inspect::compute_ref(&app, tag, &request).unwrap_or_else(|error| {
        assert_eq!(error, "missing path");
        DefaultRoute::compute_ref(&app, tag, &request)
    });
    assert_eq!(destination, "Blue");
    assert_eq!(app.defaults.get(), 1);

    request.path.push_str("/preview");
    assert_eq!(
        block_on(Policy::handle_ref(&app, tag, &request)),
        Ok("Green")
    );
}
