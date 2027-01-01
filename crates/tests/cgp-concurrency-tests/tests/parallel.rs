extern crate cgp_core as cgp;

use core::num::NonZeroUsize;
use std::cell::{Cell, RefCell};

use async_channel::{Receiver, bounded};
use cgp::component::UseContext;
use cgp::prelude::*;
use cgp::types::TypeProviderComponent;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream;
use cgp_concurrency::stream::{Inherit, StreamLifecycleComponent};
use cgp_handler::{CanCompute, Computer, ComputerComponent, PipeHandlers};
use futures_lite::StreamExt;
use futures_lite::future::{block_on, poll_once};

struct Run;

#[test]
fn a_map_slot_stays_occupied_until_all_parallel_branches_finish() {
    #[derive(HasField)]
    struct App {
        map_limit: NonZeroUsize,
        started: [Cell<usize>; 2],
    }

    impl HasErrorType for App {
        type Error = usize;
    }

    // Hold one branch per item. The other can fail immediately.
    type Input = (usize, Receiver<()>);
    struct Check<const INDEX: usize>;

    #[cgp_impl(Check<INDEX>)]
    impl<const INDEX: usize> Handler<Run, Input> for App {
        type Output = ();

        async fn handle(&self, _: PhantomData<Run>, (held, gate): Input) -> Result<(), usize> {
            let started = &self.started[INDEX];
            started.set(started.get() + 1);
            if INDEX == held {
                gate.recv().await.unwrap();
            }
            Err(INDEX)
        }
    }

    #[cgp_impl(new Publish)]
    impl Handler<Run, Product![(), ()]> for App {
        type Output = ();

        async fn handle(&self, _: PhantomData<Run>, _: Product![(), ()]) -> Result<(), usize> {
            panic!("a failed parallel stage must stop the pipe")
        }
    }

    type Branches = Product![Check<0>, PipeHandlers<Product![ReturnInput, Check<1>]>];
    type Pipeline = PipeHandlers<Product![ParallelHandlers<Branches>, Publish]>;

    delegate_and_check_components! {
        App {
            AsyncExecutorComponent: InlineExecution,
            #[check_params((Run, Input))]
            HandlerComponent: Pipeline,
        }
    }

    let app = App {
        map_limit: NonZeroUsize::MIN,
        started: Default::default(),
    };
    let (release_first, first) = bounded(1);
    let (release_second, second) = bounded(1);
    let mut run = std::pin::pin!(CollectMap::<UseContext>::compute_async(
        &app,
        PhantomData::<Run>,
        stream::iter([(0, first), (1, second)]),
    ));

    // On the first item, branch 1 fails while branch 0 waits. The slot stays occupied.
    assert!(block_on(poll_once(&mut run)).is_none());
    assert_eq!(app.started.each_ref().map(Cell::get), [1, 1]);

    // On the second item, branch 0 fails first. Its error wins, but branch 1 must finish.
    release_first.try_send(()).unwrap();
    assert!(block_on(poll_once(&mut run)).is_none());
    assert_eq!(app.started.each_ref().map(Cell::get), [2, 2]);

    release_second.try_send(()).unwrap();
    assert_eq!(block_on(run), [Err(0), Err(0)]);
}

// The two-branch case requires Clone and is checked in ParallelHandlers' rustdoc.
const _: () = {
    struct Owned;
    type Feed = futures_util::stream::Empty<Owned>;
    const fn check<P, Output, Mode, Via>()
    where
        P: for<'a> StreamPipeline<
                'a,
                ErrorOnly<()>,
                Run,
                Feed,
                Mode,
                Via,
                Item = Result<Output, ()>,
            >,
    {
    }

    check::<ParallelHandlers<Product![]>, Product![], _, _>();
    check::<ParallelHandlers<Product![ReturnInput]>, Product![Owned], _, _>();
};

#[test]
fn empty_groups_yield_to_the_executor_and_report_every_request() {
    type Empty = ParallelHandlers<Product![]>;
    let app = ErrorOnly::<()>::default();
    let rows = Empty::stream(&app, PhantomData::<Run>, stream::iter(0..1024));
    let mut drain = core::pin::pin!(rows.collect::<Vec<_>>());

    // No branch can suspend this stream. It must still give other work a turn.
    let wake = cgp_concurrency_tests::join_notification(&mut drain);
    assert_eq!(wake.try_recv(), Ok(()));
    assert_eq!(block_on(drain), vec![Ok(product![]); 1024]);
}

#[test]
fn a_delegated_group_reads_on_demand_and_releases_its_owned_source() {
    struct App;
    impl HasErrorType for App {
        type Error = ();
    }

    type AppRef<'a> = &'a App;
    type Both = ParallelHandlers<Product![ReturnInput, ReturnInput]>;
    delegate_components! { App { AsyncExecutorComponent: InlineExecution } }
    delegate_and_check_components! {
        <'a> AppRef<'a> {
            #[check_params((Run, ()))]
            ComputerComponent: Both,
        }
    }

    let app = App;
    let (feed, source) = bounded(2);
    feed.try_send(7).unwrap();
    feed.try_send(8).unwrap();
    {
        let mut rows = core::pin::pin!((&app).compute(PhantomData::<Run>, ()).attach(source));
        assert_eq!(feed.len(), 2);
        assert_eq!(block_on(rows.next()), Some(Ok(product![7, 7])));
        assert_eq!(feed.len(), 1);
    }
    assert!(feed.is_closed());
}

#[test]
fn only_extra_branches_clone_and_the_last_receives_the_original() {
    struct Input<'a> {
        clones: &'a Cell<usize>,
        original: bool,
    }

    impl Clone for Input<'_> {
        fn clone(&self) -> Self {
            self.clones.set(self.clones.get() + 1);
            Self {
                clones: self.clones,
                original: false,
            }
        }
    }

    type One = ParallelHandlers<Product![ReturnInput]>;
    type Three = ParallelHandlers<Product![One, ReturnInput, ReturnInput]>;
    let clones = Cell::new(0);
    let input = Input {
        clones: &clones,
        original: true,
    };
    let app = ErrorOnly::<()>::default();
    let groups = Three::stream(&app, PhantomData::<Run>, stream::once(input));
    let product![product![first], second, last] = block_on(core::pin::pin!(groups).next())
        .expect("one group")
        .unwrap();
    assert_eq!(clones.get(), 2);
    assert!(!first.original && !second.original && last.original);
}

#[test]
fn context_selects_by_job_list_even_when_tag_inputs_and_outputs_match() {
    #[derive(Debug, PartialEq)]
    enum Call {
        Custom,
        Job(u8),
    }

    #[derive(Default)]
    struct Context {
        calls: RefCell<Vec<Call>>,
    }

    impl HasErrorType for Context {
        type Error = u8;
    }

    delegate_components! { <const ID: u8> Check<ID> { StreamLifecycleComponent: Inherit } }

    struct Check<const ID: u8>;

    #[cgp_impl(Check<ID>)]
    impl<const ID: u8> Handler<Run, ()> for Context {
        type Output = ();

        async fn handle(&self, _: PhantomData<Run>, _: ()) -> Result<(), u8> {
            self.calls.borrow_mut().push(Call::Job(ID));
            Err(ID)
        }
    }

    type Forward = Product![Check<1>, Check<2>];
    type Reversed = Product![Check<2>, Check<1>];
    type Joined = ParallelHandlers<Forward, UseContext>;
    type SecondFirst = ParallelHandlers<Reversed, UseContext>;

    impl ExecutesHandlers<Reversed> for RunSecondFirst {}

    // Run the second declared check first, but keep each result in its declared slot.
    #[cgp_impl(new RunSecondFirst)]
    impl AsyncComputer<Run, Product![(), ()]> for Context {
        type Output = Product![Result<(), u8>, Result<(), u8>];

        async fn compute_async(
            &self,
            code: PhantomData<Run>,
            product![first, second]: Product![(), ()],
        ) -> Self::Output {
            self.calls.borrow_mut().push(Call::Custom);
            let second = Check::<1>::handle(self, code, second).await;
            let first = Check::<2>::handle(self, code, first).await;
            product![first, second]
        }
    }

    delegate_components! {
        Context {
            open TypeProviderComponent;
            AsyncExecutorComponent: InlineExecution,
            @TypeProviderComponent.Joined: UseType<Join<Forward>>,
            @TypeProviderComponent.SecondFirst: UseType<RunSecondFirst>,
        }
    }

    let app = Context::default();
    let tag = PhantomData::<Run>;
    assert_eq!(
        block_on(core::pin::pin!(Joined::stream(&app, tag, stream::once(()))).next())
            .expect("one group")
            .unwrap_err(),
        1
    );
    // The default join is free to poll either job first.
    assert!(!app.calls.take().contains(&Call::Custom));

    // Check 1 fails first. Check 2 owns the first declared result slot.
    assert_eq!(
        block_on(core::pin::pin!(SecondFirst::stream(&app, tag, stream::once(()))).next())
            .expect("one group")
            .unwrap_err(),
        2
    );
    assert_eq!(app.calls.take(), [Call::Custom, Call::Job(1), Call::Job(2)]);

    // Both branches of the next stage receive the error under the original tag.
    type Explicit = ParallelHandlers<Reversed, UseType<RunSecondFirst>>;
    type Report = PipeHandlers<
        Product![
            Explicit,
            ParallelHandlers<Product![ReturnInput, ReturnInput]>
        ],
    >;
    assert_eq!(
        block_on(core::pin::pin!(Report::stream(&app, tag, stream::once(()))).next()),
        Some(Ok(product![Err(2), Err(2)]))
    );
    assert_eq!(app.calls.take(), [Call::Custom, Call::Job(1), Call::Job(2)]);
}

#[test]
fn a_custom_provider_can_stream_without_an_executor() {
    struct App;
    impl HasErrorType for App {
        type Error = ();
    }

    type Jobs = Product![ReturnInput];
    type Checks = ParallelHandlers<Jobs, UseType<RunHere>>;
    impl ExecutesHandlers<Jobs> for RunHere {}

    #[cgp_impl(new RunHere)]
    impl AsyncComputer<Run, Product![u8]> for App {
        type Output = Product![Result<u8, ()>];

        async fn compute_async(
            &self,
            tag: PhantomData<Run>,
            product![input]: Product![u8],
        ) -> Self::Output {
            product![ReturnInput::handle(self, tag, input).await]
        }
    }

    let tag = PhantomData::<Run>;
    let expected = block_on(Checks::handle(&App, tag, 7));
    let prepared = <Checks as Computer<&App, Run, ()>>::compute(&&App, tag, ());
    let direct = prepared.attach(stream::once(7_u8));
    let lazy = Checks::stream(&App, tag, stream::once(7_u8));
    let expected = [expected];
    assert_eq!(block_on(direct.collect::<Vec<_>>()), expected);
    assert_eq!(block_on(lazy.collect::<Vec<_>>()), expected);
}
