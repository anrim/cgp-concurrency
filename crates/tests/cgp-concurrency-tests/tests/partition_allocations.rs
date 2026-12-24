//! Measure only key extraction and mapping. The allocator observes this whole binary.
#![expect(
    clippy::needless_lifetimes,
    reason = "the CGP marker omits the output borrowing the revision"
)]

use core::cell::Cell;
use core::num::NonZeroUsize;
use core::pin::pin;
use core::sync::atomic::AtomicUsize;
use core::sync::atomic::Ordering::Relaxed;
use core::task::{Context, Waker};
use std::rc::Rc;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream::Layout;
use cgp_handler::{Computer, ComputerComponent, Promote, PromoteAsync};
use futures_lite::future::{block_on, yield_now};
use futures_util::StreamExt;
use mod_alloc::ModAlloc;

#[global_allocator]
static HEAP: ModAlloc = ModAlloc::new();
static MAPPED: AtomicUsize = AtomicUsize::new(0);

struct Revision {
    article: String,
    extractions: Cell<usize>,
}

impl Revision {
    fn key(&self) -> &str {
        self.extractions.set(self.extractions.get() + 1);
        &self.article
    }
}

type Publish = Rc<()>;
const TAG: PhantomData<Publish> = PhantomData;

#[derive(HasField)]
struct App {
    layout: Layout,
    route_capacity: NonZeroUsize,
}

impl HasErrorType for App {
    type Error = ();
}

#[cgp_impl(new ReadKey)]
impl<'a> Computer<Publish, &'a Revision> for App {
    type Output = &'a str;

    fn compute(&self, _: PhantomData<Publish>, item: &'a Revision) -> &'a str {
        item.key()
    }
}

#[cgp_impl(new Suspend)]
impl<'a> Handler<Publish, &'a Revision> for App {
    type Output = &'a str;

    fn handle(
        &self,
        _: PhantomData<Publish>,
        item: &'a Revision,
    ) -> impl Future<Output = Result<&'a str, ()>> {
        let key = item.key();
        async move {
            yield_now().await;
            Ok(key)
        }
    }
}

#[cgp_impl(new Observe)]
impl Computer<Publish, &str> for Layout {
    type Output = usize;

    fn compute(&self, tag: PhantomData<Publish>, key: &str) -> usize {
        assert_eq!(key, "article");
        assert_eq!(MAPPED.swap(key.as_ptr() as usize, Relaxed), 0);
        StableHash::compute(self, tag, key)
    }
}

#[test]
fn sync_and_suspended_assignments_borrow_the_delivered_buffer_without_allocating() {
    fn transferable<T: Send>(value: T) -> T {
        value
    }

    let app = App {
        layout: Layout {
            count: NonZeroUsize::new(3).unwrap(),
            seed: 11,
        },
        route_capacity: NonZeroUsize::MIN,
    };
    let revision = || Revision {
        article: "article".into(),
        extractions: Cell::new(0),
    };
    let item = revision();
    let mut cx = Context::from_waker(Waker::noop());
    type SyncKey = PromoteAsync<Promote<ReadKey>>;
    let before = HEAP.snapshot().alloc_count;
    let sync = ByKey::<SyncKey, Observe>::handle(&app, TAG, (&item, app.layout));
    assert_eq!(pin!(sync).poll(&mut cx), core::task::Poll::Ready(Ok(2)));
    assert_eq!(MAPPED.swap(0, Relaxed), item.article.as_ptr() as usize);
    assert_eq!(HEAP.snapshot().alloc_count, before);

    // Neither the !Send tag nor the !Sync revision can cross the suspension.
    let before = HEAP.snapshot().alloc_count;
    let call = transferable(ByKey::<Suspend, Observe>::handle(
        &app,
        TAG,
        (&item, app.layout),
    ));
    let mut call = pin!(call);
    assert!(call.as_mut().poll(&mut cx).is_pending());
    assert_eq!(MAPPED.load(Relaxed), 0);
    assert_eq!(call.poll(&mut cx), core::task::Poll::Ready(Ok(2)));
    assert_eq!(MAPPED.swap(0, Relaxed), item.article.as_ptr() as usize);
    assert_eq!(HEAP.snapshot().alloc_count, before);

    fn delivered<E>(app: &App, item: Revision)
    where
        for<'a> E: Handler<App, Publish, &'a Revision, Output = &'a str>,
    {
        let original = item.article.as_ptr() as usize;
        let (owner, mut outputs) =
            Partition::<(), ByKey<E, Observe>>::start(app, TAG, stream::once(item));
        let id = outputs.ids().nth(2).unwrap();
        let mut reader = pin!(outputs.take(id).unwrap());
        assert!(matches!(
            block_on(pin!(owner).as_mut().wait()),
            Some(RouteOutcome::Exhausted)
        ));
        let item = block_on(reader.next()).unwrap();
        assert_eq!(MAPPED.swap(0, Relaxed), original);
        assert_eq!(item.article.as_ptr() as usize, original);
        assert_eq!(item.extractions.get(), 1);
    }
    delivered::<SyncKey>(&app, revision());
    delivered::<Suspend>(&app, revision());
}
