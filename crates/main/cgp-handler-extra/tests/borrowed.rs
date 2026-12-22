extern crate cgp_core as cgp;

use std::cell::Cell;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};

use cgp::prelude::*;
use cgp_handler::{
    AsyncComputerRef, AsyncComputerRefComponent, ComputerRef, ComputerRefComponent, HandlerRef,
    HandlerRefComponent, Producer, ProducerComponent, TryComputerRef, TryComputerRefComponent,
};
use cgp_handler_extra::borrowed::{Promote, PromoteAsync, TryPromote};
use futures_lite::future::block_on;

type Tag = Rc<()>;
const TAG: PhantomData<Tag> = PhantomData;
type Decision = Result<bool, &'static str>;
struct Item<'a, T>(&'a T);

#[derive(Default)]
struct App {
    input: Cell<Option<*const ()>>,
    gate: Option<async_channel::Receiver<()>>,
    completed: Cell<usize>,
    dropped: Cell<usize>,
}

impl HasErrorType for App {
    type Error = &'static str;
}

impl App {
    fn start<T>(&self, item: &Item<'_, T>) {
        assert!(
            self.input
                .replace(Some(std::ptr::from_ref(item).cast()))
                .is_none()
        );
    }

    #[track_caller]
    fn check_call<T>(&self, item: &Item<'_, T>) {
        assert_eq!(self.input.take(), Some(std::ptr::from_ref(item).cast()));
    }

    fn read_async<T: Copy>(&self, item: &Item<'_, T>) -> impl Future<Output = T> {
        // Count invocation even if the returned future is never polled.
        self.start(item);
        let guard = InFlight(self);
        async move {
            let _guard = guard;
            if let Some(gate) = &self.gate {
                gate.recv().await.unwrap();
            }
            self.completed.set(self.completed.get() + 1);
            *item.0
        }
    }
}

struct InFlight<'a>(&'a App);

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.0.dropped.set(self.0.dropped.get() + 1);
    }
}

// Each source supplies just one interface.
#[cgp_impl(new Read)]
impl<T: Copy> ComputerRef<Tag, Item<'_, T>> for App {
    type Output = T;

    fn compute_ref(&self, _: PhantomData<Tag>, item: &Item<'_, T>) -> T {
        self.start(item);
        *item.0
    }
}

#[cgp_impl(new Check)]
impl TryComputerRef<Tag, Item<'_, Decision>> for App {
    type Output = bool;

    fn try_compute_ref(&self, _: PhantomData<Tag>, item: &Item<'_, Decision>) -> Decision {
        self.start(item);
        *item.0
    }
}

#[cgp_impl(new ReadAsync)]
impl<T: Copy> AsyncComputerRef<Tag, Item<'_, T>> for App {
    type Output = T;

    fn compute_async_ref(
        &self,
        _: PhantomData<Tag>,
        item: &Item<'_, T>,
    ) -> impl Future<Output = T> {
        self.read_async(item)
    }
}

#[cgp_impl(new CheckAsync)]
impl HandlerRef<Tag, Item<'_, Decision>> for App {
    type Output = bool;

    fn handle_ref(
        &self,
        _: PhantomData<Tag>,
        item: &Item<'_, Decision>,
    ) -> impl Future<Output = Decision> {
        self.read_async(item)
    }
}

// Keep each result assertion paired with the single-call and identity checks.
struct Calls<'a, T> {
    app: App,
    item: Item<'a, T>,
}

impl<'a, T> Calls<'a, T> {
    fn new(value: &'a T) -> Self {
        Self {
            app: App::default(),
            item: Item(value),
        }
    }

    #[track_caller]
    fn call<O>(&self, method: impl FnOnce(&App, PhantomData<Tag>, &Item<'a, T>) -> O) -> O {
        let output = method(&self.app, TAG, &self.item);
        self.app.check_call(&self.item);
        output
    }

    #[track_caller]
    fn run<O>(&self, method: impl AsyncFnOnce(&App, PhantomData<Tag>, &Item<'a, T>) -> O) -> O {
        self.call(|app, tag, item| block_on(method(app, tag, item)))
    }
}

#[test]
fn either_order_makes_a_plain_check_awaitable_and_fallible() {
    type AsyncFirst = Promote<PromoteAsync<Read>>;
    type FallibleFirst = PromoteAsync<Promote<Read>>;

    for value in [true, false] {
        let calls = Calls::new(&value);
        let direct = calls.call(Read::compute_ref);
        let direct_async = calls.run(ReadAsync::compute_async_ref);
        assert_eq!(calls.call(Promote::<Read>::try_compute_ref), Ok(direct));
        assert_eq!(calls.run(PromoteAsync::<Read>::compute_async_ref), direct);
        assert_eq!(
            calls.run(Promote::<ReadAsync>::handle_ref),
            Ok(direct_async)
        );
        assert_eq!(calls.run(AsyncFirst::handle_ref), Ok(direct));
        assert_eq!(calls.run(FallibleFirst::handle_ref), Ok(direct));
    }
}

const DECISIONS: [Decision; 3] = [Ok(true), Ok(false), Err("denied")];
type Twice<P> = TryPromote<TryPromote<P>>;

#[test]
fn awaiting_a_fallible_check_preserves_success_and_failure() {
    for value in DECISIONS {
        let calls = Calls::new(&value);
        let direct = calls.call(Check::try_compute_ref);
        assert_eq!(calls.run(PromoteAsync::<Check>::handle_ref), direct);
    }
}

#[test]
fn synchronous_results_can_be_wrapped_propagated_or_inspected() {
    for value in DECISIONS {
        let calls = Calls::new(&value);
        let data = calls.call(Read::compute_ref);
        let checked = calls.call(Check::try_compute_ref);

        let nested: Result<Decision, _> = calls.call(Promote::<Read>::try_compute_ref);
        assert_eq!(nested, Ok(data));
        let propagated: Decision = calls.call(TryPromote::<Read>::try_compute_ref);
        let inspected: Decision = calls.call(TryPromote::<Check>::compute_ref);
        assert_eq!(propagated, data);
        assert_eq!(inspected, checked);
        assert_eq!(calls.call(Twice::<Read>::compute_ref), data);
        assert_eq!(calls.call(Twice::<Check>::try_compute_ref), checked);
    }
}

#[test]
fn asynchronous_results_can_be_wrapped_propagated_or_inspected() {
    for value in DECISIONS {
        let calls = Calls::new(&value);
        let data = calls.run(ReadAsync::compute_async_ref);
        let handled = calls.run(CheckAsync::handle_ref);

        let nested: Result<Decision, _> = calls.run(Promote::<ReadAsync>::handle_ref);
        assert_eq!(nested, Ok(data));
        let propagated: Decision = calls.run(TryPromote::<ReadAsync>::handle_ref);
        let inspected: Decision = calls.run(TryPromote::<CheckAsync>::compute_async_ref);
        assert_eq!(propagated, data);
        assert_eq!(inspected, handled);
        assert_eq!(calls.run(Twice::<ReadAsync>::compute_async_ref), data);
        assert_eq!(calls.run(Twice::<CheckAsync>::handle_ref), handled);
    }
}

#[test]
fn unpolled_promotions_do_not_run_synchronous_sources() {
    let app = App::default();
    let item = Item(&Ok(false));
    drop(PromoteAsync::<Read>::compute_async_ref(&app, TAG, &item));
    drop(PromoteAsync::<Check>::handle_ref(&app, TAG, &item));
    assert!(app.input.get().is_none());
}

struct Signal(AtomicBool);

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[track_caller]
fn poll_gated(
    app: &App,
    call: impl Future<Output = Decision>,
    release: &async_channel::Sender<()>,
    complete: Option<Decision>,
) {
    let signal = Arc::new(Signal(AtomicBool::new(false)));
    let waker = Waker::from(signal.clone());
    let mut cx = Context::from_waker(&waker);
    let mut call = pin!(call);
    assert!(call.as_mut().poll(&mut cx).is_pending());
    assert!(app.input.get().is_some());
    assert!(call.as_mut().poll(&mut cx).is_pending());
    assert_eq!(app.dropped.get(), 0);
    assert!(!signal.0.load(Ordering::SeqCst));
    if let Some(expected) = complete {
        release.try_send(()).unwrap();
        assert!(signal.0.load(Ordering::SeqCst));
        assert_eq!(call.poll(&mut cx), Poll::Ready(expected));
    }
}

#[track_caller]
fn check_lifecycle<'a, T: Copy + std::fmt::Debug + PartialEq>(
    method: impl AsyncFn(&App, PhantomData<Tag>, &Item<'a, T>) -> Decision,
    value: &'a T,
    expected: Decision,
    retry: &'a T,
) {
    for complete in [Some(expected), None] {
        let (release, gate) = async_channel::bounded(1);
        let app = App {
            gate: Some(gate),
            ..App::default()
        };
        let mut item = Item(value);
        drop(method(&app, TAG, &item));
        assert!(app.input.get().is_none());

        poll_gated(&app, method(&app, TAG, &item), &release, complete);
        app.check_call(&item);
        assert_eq!(app.dropped.get(), 1);
        item.0 = retry;
        assert_eq!(Read::compute_ref(&app, TAG, &item), *retry);
        app.check_call(&item);
        if complete.is_none() {
            release.try_send(()).unwrap();
        }
        assert_eq!(app.completed.get(), usize::from(complete.is_some()));
    }
}

#[test]
fn async_sources_start_once_and_release_the_borrow_on_completion_or_drop() {
    check_lifecycle(Promote::<ReadAsync>::handle_ref, &false, Ok(false), &true);
    for result in DECISIONS {
        check_lifecycle(
            TryPromote::<ReadAsync>::handle_ref,
            &result,
            result,
            &Ok(true),
        );
        check_lifecycle(
            TryPromote::<CheckAsync>::compute_async_ref,
            &result,
            result,
            &Ok(true),
        );
    }
}

// Neither the producer nor either infallible promotion needs HasErrorType.
struct Settings {
    default: bool,
    calls: Cell<usize>,
}

#[cgp_impl(new DefaultCheck)]
impl Producer<Tag> for Settings {
    type Output = bool;

    fn produce(&self, _: PhantomData<Tag>) -> bool {
        self.calls.set(self.calls.get() + 1);
        self.default
    }
}

#[test]
fn a_default_reads_current_settings_for_unrelated_inputs() {
    struct Request(String);
    struct Document(Rc<u8>);
    let request = Request("preview".into());
    let document = Document(Rc::new(7));
    let mut app = Settings {
        default: false,
        calls: Cell::new(0),
    };
    type DefaultForItem = Promote<DefaultCheck>;

    let direct = DefaultCheck::produce(&app, TAG);
    assert_eq!(DefaultForItem::compute_ref(&app, TAG, &request), direct);
    assert_eq!(app.calls.get(), 2);
    app.default = true;
    assert!(DefaultForItem::compute_ref(&app, TAG, &document));
    assert_eq!(app.calls.get(), 3);
    assert!(block_on(PromoteAsync::<DefaultForItem>::compute_async_ref(
        &app, TAG, &request
    )));
    assert_eq!(app.calls.get(), 4);
    assert_eq!(request.0, "preview");
    assert_eq!(*document.0, 7);
}
