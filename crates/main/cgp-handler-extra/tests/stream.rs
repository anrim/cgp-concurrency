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
use cgp_handler_extra::stream::IntoStream;
use futures_core::Stream;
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

struct Indices<'a, S> {
    app: &'a App,
    source: S,
}

#[cgp_impl(new ToIndex)]
impl<'a, S: IntoStream<Item = usize>> Computer<Read, S> for &'a App {
    type Output = Indices<'a, S>;

    fn compute(&self, _: PhantomData<Read>, source: S) -> Self::Output {
        self.calls.borrow_mut().push("build indices");
        Indices { app: self, source }
    }
}

impl<S: IntoStream<Item = usize>> IntoStream for Indices<'_, S> {
    type Item = usize;

    fn into_stream(self) -> impl Stream<Item = usize> {
        let source = self.source.into_stream();
        self.app.calls.borrow_mut().push("convert indices");
        source.map(move |number| {
            self.app.calls.borrow_mut().push("index item");
            number - 1
        })
    }
}

struct Labels<'a, S> {
    app: &'a App,
    source: S,
}

#[cgp_impl(new LookupLabel)]
impl<'a, S: IntoStream<Item = usize>> Computer<Read, S> for &'a App {
    type Output = Labels<'a, S>;

    fn compute(&self, _: PhantomData<Read>, source: S) -> Self::Output {
        self.calls.borrow_mut().push("build labels");
        Labels { app: self, source }
    }
}

impl<'a, S: IntoStream<Item = usize>> IntoStream for Labels<'a, S> {
    type Item = &'a str;

    fn into_stream(self) -> impl Stream<Item = &'a str> {
        let source = self.source.into_stream();
        self.app.calls.borrow_mut().push("convert labels");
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

fn build_stream<'a, P, Input, T>(
    app: &'a App,
    tag: PhantomData<Read>,
    input: Input,
) -> impl Stream<Item = T>
where
    P: Computer<&'a App, Read, Input, Output: IntoStream<Item = T>>,
{
    P::stream(app, tag, input)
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
    let output = Pipeline::stream(&app, PhantomData::<Read>, source.as_mut());
    assert_eq!(polls.get(), 0);
    // Providers may record conversion before or after converting their input.
    let mut construction = app.calls.take();
    construction.sort_unstable();
    assert_eq!(
        construction,
        [
            "build indices",
            "build labels",
            "convert indices",
            "convert labels"
        ]
    );

    let label = block_on(first_item(output)).unwrap();
    assert!(core::ptr::eq(label, app.labels[1].as_str()));
    assert_eq!(polls.get(), 1);
    assert_eq!(app.calls.take(), ["index item", "label item"]);
    assert_eq!(block_on(source.next()), Some(1));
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
