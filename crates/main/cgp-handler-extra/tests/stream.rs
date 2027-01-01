#![expect(
    clippy::needless_lifetimes,
    reason = "The Computer outputs need the named lifetime, but the generated marker impls omit those outputs"
)]

extern crate cgp_core as cgp;

use core::cell::{Cell, RefCell};
use core::pin::pin;
use core::task::Poll;
use std::rc::Rc;

use cgp::prelude::*;
use cgp_handler::{CanCompute, Computer, ComputerComponent, PipeHandlers};
use cgp_handler_extra::StreamPipeline;
use cgp_handler_extra::stream::{AttachStream, IntoStream};
use futures_lite::Stream;
use futures_lite::future::block_on;
use futures_lite::stream::{self, StreamExt};

struct Read;

struct App {
    labels: [String; 2],
    calls: RefCell<Vec<&'static str>>,
}

delegate_components! { App { ComputerComponent: SkipFirstReading } }

#[cgp_impl(new SkipFirstReading)]
impl<S: Stream> Computer<Read, S> for App {
    type Output = stream::Skip<S>;

    fn compute(&self, _: PhantomData<Read>, source: S) -> Self::Output {
        self.calls.borrow_mut().push("prepare source");
        source.skip(1)
    }
}

struct Indices<'a>(&'a App);

#[cgp_impl(new ToIndex)]
impl<'a> Computer<Read, ()> for &'a App {
    type Output = Indices<'a>;

    fn compute(&self, _: PhantomData<Read>, (): ()) -> Self::Output {
        self.calls.borrow_mut().push("build indices");
        Indices(self)
    }
}

impl<S: Stream<Item = usize>> AttachStream<S> for Indices<'_> {
    type Item = usize;

    fn attach(self, source: S) -> impl Stream<Item = usize> {
        self.0.calls.borrow_mut().push("attach indices");
        source.map(move |number| {
            self.0.calls.borrow_mut().push("index item");
            number - 1
        })
    }
}

struct Labels<'a, Stage> {
    app: &'a App,
    indices: Stage,
}

#[cgp_impl(new LookupLabel)]
impl<'a, Stage> Computer<Read, Stage> for &'a App {
    type Output = Labels<'a, Stage>;

    fn compute(&self, _: PhantomData<Read>, indices: Stage) -> Self::Output {
        self.calls.borrow_mut().push("build labels");
        Labels { app: self, indices }
    }
}

impl<'a, S: Stream, Stage: AttachStream<S, Item = usize>> AttachStream<S> for Labels<'a, Stage> {
    type Item = &'a str;

    fn attach(self, source: S) -> impl Stream<Item = &'a str> {
        let source = self.indices.attach(source);
        self.app.calls.borrow_mut().push("attach labels");
        source.then(move |index| {
            self.app.calls.borrow_mut().push("label item");
            async move { self.app.labels[index].as_str() }
        })
    }
}

async fn first_item<S: Stream>(source: S) -> Option<S::Item> {
    pin!(source).next().await
}

type Pipeline = PipeHandlers<Product![ToIndex, LookupLabel]>;

// Downstream callers can name the output using only the original pipeline bound.
fn attached_items<'a, P, S: Stream>(
    app: &'a App,
    tag: PhantomData<Read>,
    source: S,
) -> impl Stream<Item = <P::Output as AttachStream<S>>::Item>
where
    P: StreamPipeline<'a, App, Read, S>,
{
    P::stream(app, tag, source)
}

// Both entry points must accept the same computer output, including borrows.
fn attach_now<'a, P, S: Stream>(
    app: &'a App,
    tag: PhantomData<Read>,
    source: S,
) -> impl Stream<Item = P::Item>
where
    P: StreamPipeline<'a, App, Read, S>,
{
    let prepared: P::Output = P::Setup::compute(&app, tag, ());
    prepared.attach(source)
}

fn build_stream<'a, P, S: Stream, T>(
    app: &'a App,
    tag: PhantomData<Read>,
    source: S,
) -> impl Stream<Item = T>
where
    P: Computer<&'a App, Read, (), Output: AttachStream<S, Item = T>>,
{
    P::stream(app, tag, source)
}

#[test]
fn wired_source_feeds_a_generic_stream_pipeline() {
    let app = App {
        labels: ["first".into(), "second".into()],
        calls: RefCell::default(),
    };
    let tag = PhantomData::<Read>;
    let readings = app.compute(tag, stream::iter([1, 2]));
    assert_eq!(app.calls.take(), ["prepare source"]);

    let labels = build_stream::<Pipeline, _, _>(&app, tag, readings);
    assert_eq!(block_on(labels.collect::<Vec<_>>()), ["second"]);
    assert!(!app.calls.borrow().contains(&"prepare source"));
}

#[test]
fn composed_stages_read_only_on_demand_and_yield_an_application_borrow() {
    let app = App {
        labels: ["first".into(), "second".into()],
        calls: RefCell::default(),
    };
    let polls = Rc::new(Cell::new(0));
    let source_polls = Rc::clone(&polls);
    let mut readings = [2_usize, 1].into_iter();
    let source = stream::poll_fn(move |_| {
        source_polls.set(source_polls.get() + 1);
        Poll::Ready(readings.next())
    })
    // The async item future makes the borrowed source require pinning.
    .then(|reading| async move { reading });
    let mut source = pin!(source);
    let output = attached_items::<Pipeline, _>(&app, PhantomData::<Read>, source.as_mut());
    assert_eq!(polls.get(), 0);
    assert_eq!(app.calls.take(), ["build indices", "build labels"]);

    let label = block_on(first_item(output)).unwrap();
    assert!(core::ptr::eq(label, app.labels[1].as_str()));
    assert_eq!(polls.get(), 1);
    assert_eq!(
        app.calls.take(),
        [
            "attach indices",
            "attach labels",
            "index item",
            "label item"
        ]
    );
    assert_eq!(block_on(source.next()), Some(1));
}

#[test]
fn both_paths_prepare_once_and_only_differ_in_attachment_time() {
    let app = App {
        labels: ["first".into(), "second".into()],
        calls: RefCell::default(),
    };
    let tag = PhantomData::<Read>;
    let direct = attach_now::<Pipeline, _>(&app, tag, stream::once(2));
    assert_eq!(
        app.calls.take(),
        [
            "build indices",
            "build labels",
            "attach indices",
            "attach labels"
        ]
    );
    let lazy = Pipeline::stream(&app, tag, stream::once(2));
    assert_eq!(app.calls.take(), ["build indices", "build labels"]);
    assert_eq!(block_on(first_item(direct)), Some("second"));
    assert_eq!(app.calls.take(), ["index item", "label item"]);
    assert_eq!(block_on(first_item(lazy)), Some("second"));
    assert_eq!(
        app.calls.take(),
        [
            "attach indices",
            "attach labels",
            "index item",
            "label item"
        ]
    );
}

#[test]
fn converts_an_owned_native_stream_that_borrows_local_data() {
    let label = Rc::new(String::from("local"));
    let source = stream::once_future(async { label.as_str() });
    let mut output = pin!(IntoStream::into_stream(source));

    assert!(core::ptr::eq(
        block_on(output.next()).unwrap(),
        label.as_str()
    ));
    assert_eq!(block_on(output.next()), None);
}
