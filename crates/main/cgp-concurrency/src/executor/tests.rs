use alloc::rc::Rc;
use core::borrow::Borrow;
use core::pin::pin;

use async_channel::{Receiver, bounded};
use cgp::prelude::*;
use cgp_handler::{Handler, HandlerComponent, PromoteRef};
use futures_lite::future::{block_on, poll_once};

use super::{BindBranches, InlineExecution, StartBranch};
use crate::Keep;

struct App {
    prefix: Rc<str>,
    proceed: Receiver<()>,
}
struct Publish;

impl HasErrorType for App {
    type Error = ();
}

#[cgp_impl(new Matches)]
impl Handler<Publish, &Rc<str>> for App {
    type Output = bool;

    async fn handle(&self, _: PhantomData<Publish>, title: &Rc<str>) -> Result<bool, ()> {
        self.proceed.recv().await.unwrap();
        Ok(title.starts_with(self.prefix.as_ref()))
    }
}

// A stage can dispatch one item without graph storage, a batch limit or an output vector.
async fn select<Exec>(app: App, title: Rc<str>) -> Option<Rc<str>>
where
    Exec: BindBranches<App> + StartBranch<App, Publish, Keep<PromoteRef<Matches>>, Rc<str>>,
{
    let bound = Exec::bind(&app);
    Exec::start(bound.borrow(), title).await.unwrap()
}

#[test]
fn a_blocked_delivery_owns_the_match_after_dispatch_releases_the_context() {
    let (tx, rx) = bounded(1);
    tx.try_send(Rc::from("queued")).unwrap();
    let (release, proceed) = bounded(1);
    let app = App {
        prefix: Rc::from("ready"),
        proceed,
    };
    let title = Rc::from("ready to publish");
    let context = Rc::downgrade(&app.prefix);
    let item = Rc::downgrade(&title);
    {
        let mut send = pin!(async move {
            let selected = select::<InlineExecution>(app, title).await.unwrap();
            tx.send(selected).await.unwrap();
        });

        // The predicate is borrowing the item and the context.
        assert!(block_on(poll_once(&mut send)).is_none());
        assert!(context.upgrade().is_some());
        assert!(item.upgrade().is_some());

        // Once the predicate returns, only the full queue holds up delivery.
        release.try_send(()).unwrap();
        assert!(block_on(poll_once(&mut send)).is_none());
        assert!(context.upgrade().is_none());
        assert!(item.upgrade().is_some());
    }
    assert!(item.upgrade().is_none());
    assert_eq!(rx.try_recv().unwrap().as_ref(), "queued");
    assert!(rx.is_closed());
}
