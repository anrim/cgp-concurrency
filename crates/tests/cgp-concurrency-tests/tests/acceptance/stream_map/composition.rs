use core::cell::Cell;
use core::num::NonZeroUsize;
use core::pin::pin;

use async_channel::{Receiver, RecvError, Sender, bounded};
use cgp::field::impls::UseField;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream::AttachStream;
use cgp_concurrency_tests::try_finish;
use cgp_handler::{Computer, ComputerComponent, HandlerRef, HandlerRefComponent, PipeHandlers};
use futures_util::stream::{self, Stream, StreamExt};

use crate::fixture::prefilled_inbox;

struct Review;
type Row = (u8, Receiver<bool>);
type Decision = Result<Option<Row>, RecvError>;
type Select = Map<Keep<Approved>>;
type Record = Map<RecordDecision, UseField<Symbol!("record_limit")>>;

#[derive(Default)]
struct Counts {
    reads: Cell<usize>,
    handoffs: Cell<usize>,
    deliveries: Cell<usize>,
}

impl Counts {
    fn outstanding(&self) -> (usize, usize) {
        (
            self.reads.get() - self.handoffs.get(),
            self.handoffs.get() - self.deliveries.get(),
        )
    }
}

#[derive(HasField)]
struct App<'a> {
    map_limit: NonZeroUsize,
    record_limit: NonZeroUsize,
    record: Receiver<()>,
    counts: &'a Counts,
}

impl<'a> App<'a> {
    fn new(counts: &'a Counts) -> (Sender<()>, Self) {
        let (release, record) = bounded(1);
        (
            release,
            Self {
                map_limit: NonZeroUsize::new(2).unwrap(),
                record_limit: NonZeroUsize::MIN,
                record,
                counts,
            },
        )
    }
}

impl HasErrorType for App<'_> {
    type Error = RecvError;
}

delegate_components! { <'a> App<'a> { AsyncExecutorComponent: InlineExecution } }

#[cgp_impl(new Approved)]
impl HandlerRef<Review, Row> for App<'_> {
    type Output = bool;

    async fn handle_ref(&self, _: PhantomData<Review>, row: &Row) -> Result<bool, RecvError> {
        row.1.recv().await
    }
}

#[cgp_impl(new RecordDecision)]
impl Handler<Review, Decision> for App<'_> {
    type Output = Option<u8>;

    async fn handle(
        &self,
        _: PhantomData<Review>,
        decision: Decision,
    ) -> Result<Option<u8>, RecvError> {
        self.record.recv().await?;
        decision.map(|row| row.map(|(id, _)| id))
    }
}

// Count at the stream boundary, including when a completed result is an error or a rejection.
struct Handoffs<'a, Previous>(&'a Counts, Previous);

#[cgp_impl(new CountHandoffs)]
impl<'a, Previous> Computer<Review, Previous> for &App<'a> {
    type Output = Handoffs<'a, Previous>;

    fn compute(&self, _: PhantomData<Review>, previous: Previous) -> Self::Output {
        Handoffs(self.counts, previous)
    }
}

impl<S: Stream, Previous: AttachStream<S>> AttachStream<S> for Handoffs<'_, Previous> {
    type Item = Previous::Item;

    fn attach(self, source: S) -> impl Stream<Item = Self::Item> {
        let Self(counts, previous) = self;
        previous.attach(source).inspect(move |_| {
            counts.handoffs.set(counts.handoffs.get() + 1);
            assert!(
                counts.outstanding().1 <= 1,
                "downstream read ahead of its slot"
            );
        })
    }
}

#[test]
fn named_pipe_charges_each_map_until_its_own_delivery() {
    type Pipeline = PipeHandlers<Product![Select, CountHandoffs, Record]>;

    let counts = Counts::default();
    let (record, app) = App::new(&counts);
    let (a, first) = bounded(1);
    let (b, second) = bounded(1);
    let (c, third) = bounded(1);
    let source = stream::iter([(1, first), (2, second), (3, third)]).inspect(|_| {
        counts.reads.set(counts.reads.get() + 1);
        assert!(
            counts.outstanding().0 <= 2,
            "upstream read ahead of its slots"
        );
    });
    let output = Pipeline::stream(&app, PhantomData::<Review>, source)
        .inspect(|_| counts.deliveries.set(counts.deliveries.get() + 1));
    let mut output = pin!(output);

    try_finish(pin!(output.next())).expect_err("A and B await decisions");
    assert_eq!(counts.outstanding(), (2, 0));
    b.try_send(false).unwrap();
    try_finish(pin!(output.next())).expect_err("B's rejection awaits recording");
    assert_eq!(counts.outstanding(), (1, 1));

    // A is now ready to fail. C must stay unread while B occupies the recording slot.
    drop(a);
    try_finish(pin!(output.next())).expect_err("recording is still gated");
    assert_eq!(counts.reads.get(), 2);
    assert_eq!(counts.outstanding(), (1, 1));
    record.try_send(()).unwrap();
    assert!(matches!(
        try_finish(pin!(output.next())),
        Ok(Some(Ok(None)))
    ));
    assert_eq!(counts.outstanding(), (1, 0));

    try_finish(pin!(output.next())).expect_err("A's error awaits recording");
    assert_eq!(counts.reads.get(), 3);
    assert_eq!(counts.outstanding(), (1, 1));
    record.try_send(()).unwrap();
    assert!(matches!(
        try_finish(pin!(output.next())),
        Ok(Some(Err(RecvError)))
    ));

    c.try_send(true).unwrap();
    record.try_send(()).unwrap();
    assert!(matches!(
        try_finish(pin!(output.next())),
        Ok(Some(Ok(Some(3))))
    ));
    assert!(matches!(try_finish(pin!(output.next())), Ok(None)));
    assert_eq!(counts.outstanding(), (0, 0));
}

#[test]
fn take_between_maps_limits_which_decisions_reach_the_second_handler() {
    let counts = Counts::default();
    let (record, app) = App::new(&counts);
    let tag = PhantomData::<Review>;
    let (release, slow) = bounded(1);
    let (_, ready) = prefilled_inbox(false);
    let mut decisions = pin!(Select::stream(
        &app,
        tag,
        stream::iter([(1, slow), (2, ready)])
    ));
    {
        let mut output = pin!(Record::stream(&app, tag, decisions.as_mut().take(1)));
        record.try_send(()).unwrap();
        assert!(matches!(
            try_finish(pin!(output.next())),
            Ok(Some(Ok(None)))
        ));
        assert!(matches!(try_finish(pin!(output.next())), Ok(None)));
    }
    release.try_send(true).unwrap();
    assert!(matches!(
        try_finish(pin!(decisions.next())),
        Ok(Some(Ok(Some((1, _)))))
    ));
    assert!(matches!(try_finish(pin!(decisions.next())), Ok(None)));
}
