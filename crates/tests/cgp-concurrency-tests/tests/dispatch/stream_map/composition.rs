use core::cell::Cell;
use core::num::NonZeroUsize;
use core::pin::pin;

use async_channel::{Receiver, RecvError, Sender, bounded};
use cgp::component::UseContext;
use cgp::field::impls::UseField;
use cgp::field::traits::HasField;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream::{AttachStream, FromStage, Inherit, StreamLifecycleComponent};
use cgp_concurrency_tests::{prefilled_inbox, try_finish};
use cgp_handler::{Computer, ComputerComponent, HandlerRef, HandlerRefComponent, PipeHandlers};
use futures_util::stream::{self, Stream, StreamExt};

struct Review;
type Row = (u8, Receiver<bool>);
type Decision = Result<Option<Row>, RecvError>;
type Select = Map<Keep<Approved>>;
type Record = Map<RecordDecision, UseField<Symbol!("record_limit")>>;
type CountedRecord = Map<RecordDecision, UseContext>;
type Decisions = Queue<Select, Record, UseContext>;

#[derive(Default)]
struct Counts {
    lookups: Cell<usize>,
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

impl HasField<CountedRecord> for App<'_> {
    type Value = NonZeroUsize;

    fn get_field(&self, _: PhantomData<CountedRecord>) -> &NonZeroUsize {
        let lookups = &self.counts.lookups;
        lookups.set(lookups.get() + 1);
        &self.record_limit
    }
}

impl HasField<Decisions> for App<'_> {
    type Value = NonZeroUsize;

    fn get_field(&self, _: PhantomData<Decisions>) -> &NonZeroUsize {
        let lookups = &self.counts.lookups;
        lookups.set(lookups.get() + 1);
        &NonZeroUsize::MIN
    }
}

impl HasErrorType for App<'_> {
    type Error = RecvError;
}

delegate_components! { <'a> App<'a> { AsyncExecutorComponent: InlineExecution } }

delegate_components! { Approved { StreamLifecycleComponent: Inherit } }

#[cgp_impl(new Approved)]
impl HandlerRef<Review, Row> for App<'_> {
    type Output = bool;

    async fn handle_ref(&self, _: PhantomData<Review>, row: &Row) -> Result<bool, RecvError> {
        row.1.recv().await
    }
}

delegate_components! { RecordDecision { StreamLifecycleComponent: Inherit } }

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
delegate_components! { <'a, P> Handoffs<'a, P> { StreamLifecycleComponent: FromStage<P> } }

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
fn queue_in_a_pipe_reads_its_capacity_once_and_attaches_on_first_poll() {
    type Pipeline = PipeHandlers<Product![CountHandoffs, Decisions, Map<ReturnInput>]>;
    let counts = Counts::default();
    let (release, app) = App::new(&counts);
    let (_, vote) = prefilled_inbox(true);
    let mut source =
        stream::iter([(7, vote)]).inspect(|_| counts.reads.set(counts.reads.get() + 1));
    let mut output = pin!(Pipeline::stream(&app, PhantomData::<Review>, &mut source));
    assert_eq!((counts.lookups.get(), counts.reads.get()), (1, 0));
    assert_eq!(counts.handoffs.get(), 0);
    try_finish(pin!(output.next())).expect_err("recording is gated");
    assert_eq!(counts.handoffs.get(), 1);
    release.try_send(()).unwrap();
    assert!(matches!(
        try_finish(pin!(output.next())),
        Ok(Some(Ok(Ok(Some(7)))))
    ));
    assert!(matches!(try_finish(pin!(output.next())), Ok(None)));
    assert_eq!((counts.lookups.get(), counts.reads.get()), (1, 1));
}

#[test]
fn queue_reads_its_capacity_once_even_if_dropped_before_attachment() {
    let counts = Counts::default();
    let (_, app) = App::new(&counts);
    let (_, vote) = prefilled_inbox(true);
    let source = stream::iter([(7, vote)]).inspect(|_| counts.reads.set(counts.reads.get() + 1));
    let output = Decisions::stream(&app, PhantomData::<Review>, source);
    assert_eq!(counts.lookups.get(), 1);
    drop(output);
    assert_eq!((counts.lookups.get(), counts.reads.get()), (1, 0));
}

#[test]
fn connected_maps_keep_their_own_limits_and_release_outstanding_rows() {
    let counts = Counts::default();
    let (_, review) = App::new(&counts);
    let (record, storage) = App::new(&counts);
    let tag = PhantomData::<Review>;
    let (rows, input) = bounded(5);
    let votes = [1, 2, 3, 4, 5].map(|id| {
        let (vote, decision) = bounded(1);
        if id != 1 {
            vote.try_send(true).unwrap();
        }
        rows.try_send((id, decision)).unwrap();
        vote
    });

    let decisions = Select::owned(review, tag).attach(input);
    let recorder = CountedRecord::owned(storage, tag);
    assert_eq!(counts.lookups.get(), 1);
    let mut owner = Box::pin(
        cgp_concurrency::stream::connect(NonZeroUsize::MIN, decisions)
            .start(&ErrorOnly::<()>::default(), |input| recorder.attach(input)),
    );
    // Review holds 1, recording holds 2, 3 is queued and 4 waits to send.
    // Using the two-slot default for recording would also read 5.
    try_finish(pin!(owner.next())).expect_err("recording is gated");
    assert_eq!(rows.len(), 1);
    record.try_send(()).unwrap();
    assert!(matches!(
        try_finish(pin!(owner.next())),
        Ok(Some(Ok(Some(2))))
    ));
    assert_eq!(rows.len(), 1);
    try_finish(pin!(owner.next())).expect_err("only row 3 can enter recording");
    assert!(rows.is_empty());
    assert_eq!(
        votes.each_ref().map(Sender::is_closed),
        [false, true, false, false, false]
    );
    drop(owner);
    assert_eq!(counts.lookups.get(), 1);
    assert!(votes.iter().all(Sender::is_closed));
    assert!(rows.is_closed() && record.is_closed());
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
