extern crate cgp_core as cgp;

use core::num::NonZeroUsize;
use std::cell::{Cell, RefCell};

use async_channel::{Receiver, bounded};
use cgp::component::UseContext;
use cgp::prelude::*;
use cgp::types::TypeProviderComponent;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream;
use cgp_handler::PipeHandlers;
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

#[test]
fn empty_and_singleton_groups_accept_non_clone_inputs() {
    struct Owned;
    let app = ErrorOnly::<()>::default();
    let tag = PhantomData::<Run>;
    type Empty = ParallelHandlers<Product![]>;
    type One = ParallelHandlers<Product![ReturnInput]>;
    let product![] = block_on(
        core::pin::pin!(stream::once(Owned).then(|request| Empty::handle(&app, tag, request)))
            .next(),
    )
    .expect("one group")
    .unwrap();
    let product![Owned] = block_on(
        core::pin::pin!(stream::once(Owned).then(|request| One::handle(&app, tag, request))).next(),
    )
    .expect("one group")
    .unwrap();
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
    let groups = stream::once(input).then(|input| Three::handle(&app, PhantomData::<Run>, input));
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
        block_on(
            core::pin::pin!(stream::once(()).then(|request| Joined::handle(&app, tag, request)))
                .next()
        )
        .expect("one group")
        .unwrap_err(),
        1
    );
    // The default join is free to poll either job first.
    assert!(!app.calls.take().contains(&Call::Custom));

    // Check 1 fails first. Check 2 owns the first declared result slot.
    assert_eq!(
        block_on(
            core::pin::pin!(
                stream::once(()).then(|request| SecondFirst::handle(&app, tag, request))
            )
            .next()
        )
        .expect("one group")
        .unwrap_err(),
        2
    );
    assert_eq!(app.calls.take(), [Call::Custom, Call::Job(1), Call::Job(2)]);

    // The same provider can be selected directly for the same declared jobs.
    type Explicit = ParallelHandlers<Reversed, UseType<RunSecondFirst>>;
    assert_eq!(
        block_on(
            core::pin::pin!(stream::once(()).then(|request| Explicit::handle(&app, tag, request)))
                .next()
        )
        .expect("one group")
        .unwrap_err(),
        2
    );
    assert_eq!(app.calls.take(), [Call::Custom, Call::Job(1), Call::Job(2)]);
}
