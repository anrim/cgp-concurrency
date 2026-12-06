extern crate cgp_core as cgp;

use std::cell::Cell;

use async_channel::{Receiver, bounded};
use cgp::component::UseContext;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_handler::PipeHandlers;
use futures_lite::future::{block_on, poll_once};

struct Run;

#[test]
fn a_map_slot_stays_occupied_until_all_parallel_branches_finish() {
    struct App {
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
            #[check_params((Run, Input))]
            HandlerComponent: Pipeline,
        }
    }

    let app = App {
        started: Default::default(),
    };
    let (release_first, first) = bounded(1);
    let (release_second, second) = bounded(1);
    let mut run = std::pin::pin!(BoundedParallel::<UseContext, 1>::compute_async(
        &app,
        PhantomData::<Run>,
        [(0, first), (1, second)],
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
    let product![] = block_on(Empty::handle(&app, tag, Owned)).unwrap();
    let product![Owned] = block_on(One::handle(&app, tag, Owned)).unwrap();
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
    let product![product![first], second, last] = block_on(Three::handle(
        &ErrorOnly::<()>::default(),
        PhantomData::<Run>,
        input,
    ))
    .unwrap();
    assert_eq!(clones.get(), 2);
    assert!(!first.original && !second.original && last.original);
}
