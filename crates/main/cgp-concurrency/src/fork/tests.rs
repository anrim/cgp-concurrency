use core::cell::{Cell, RefCell};

use cgp::base::types::Nil;
use cgp::component::UseFields;
use cgp::prelude::*;
use futures_lite::future::block_on;

use super::{
    Fork, ForkConfigProvider, ForkConfigProviderComponent, SpawnLocalTasks, TryHandlerTaskSpawner,
};
use crate::runtime::{CancellationToken, RuntimeGetterComponent, RuntimeTypeProviderComponent};

#[derive(Default, HasField)]
struct Parent {
    runtime: (),
    children_built: Cell<usize>,
}

#[cgp_impl(new ConfigureFork)]
impl ForkConfigProvider<Nil> for Parent {
    type Spawner = SpawnLocalTasks<Nil>;
    type Child = ();

    fn fork_child(&self) {
        self.children_built.set(self.children_built.get() + 1);
    }
}

delegate_and_check_components! {
    Parent {
        RuntimeTypeProviderComponent: UseType<()>,
        RuntimeGetterComponent: UseFields,
        #[check_params(Nil)]
        ForkConfigProviderComponent: ConfigureFork,
    }
}

#[test]
fn empty_admission_builds_the_child_once_and_accepts_a_cancelled_token() {
    let parent = Parent::default();
    let token = CancellationToken::new();
    token.request_cancel();

    let admission = Fork::<Nil>::try_fork(&parent, &token, Nil);
    assert_eq!(parent.children_built.get(), 1);
    let group = block_on(admission).unwrap();
    assert_eq!(parent.children_built.get(), 1);
    assert_eq!(block_on(group), Nil);
}

#[test]
fn cancelling_signals_only_this_groups_fresh_token_before_polling() {
    let parent = Parent::default();
    let mut tokens = alloc::vec::Vec::new();
    let mut start = || Fork::<Nil>::fork_cancellable(&parent, |t| tokens.push(t), Nil);
    let first = start();
    let second = start();

    let drain = first.cancel();
    assert!(tokens[0].is_cancelled());
    assert!(!tokens[1].is_cancelled());
    assert_eq!(block_on(second), Nil);
    assert_eq!(block_on(drain), Nil);
}

#[test]
fn empty_fork_releases_the_child_at_submission_without_a_spawner() {
    type Empty = SpawnLocalTasks<Nil>;
    let parent = Parent::default();
    let child = RefCell::new(());
    let code = PhantomData::<()>;

    let defaults = Fork::<Nil>::fork(&parent, Nil);
    assert_eq!(parent.children_built.get(), 1);
    assert_eq!(block_on(defaults), Nil);

    let group = Fork::<Nil>::fork_with(&parent, code, child.borrow_mut(), Nil);
    assert_eq!(parent.children_built.get(), 1);
    assert!(child.try_borrow_mut().is_ok());
    assert_eq!(block_on(group.join()), Nil);

    let token = CancellationToken::new();
    token.request_cancel();
    let submission = Empty::try_spawn(&parent, &token, code, child.borrow_mut(), Nil);
    assert!(child.try_borrow_mut().is_err());
    let group = block_on(submission).unwrap();
    assert!(child.try_borrow_mut().is_ok());
    assert_eq!(block_on(group), Nil);
}

// Each native adapter enables unwind containment in the portable runtime.
#[cfg(all(panic = "unwind", any(feature = "tokio", feature = "smol")))]
#[test]
fn empty_fork_remains_joinable_when_child_cleanup_panics() {
    use super::HandlerTaskSpawner;

    struct PanicOnDrop<'a>(&'a Cell<bool>);

    impl Drop for PanicOnDrop<'_> {
        fn drop(&mut self) {
            self.0.set(true);
            panic!("unused child context");
        }
    }

    type Empty = SpawnLocalTasks<Nil>;
    let parent = Parent::default();
    let dropped = Cell::new(false);
    let code = PhantomData::<()>;
    let group = Empty::spawn(&parent, code, PanicOnDrop(&dropped), Nil);
    assert!(dropped.replace(false));
    assert_eq!(block_on(group), Nil);

    let token = CancellationToken::new();
    token.request_cancel();
    let group = block_on(Empty::try_spawn(
        &parent,
        &token,
        code,
        PanicOnDrop(&dropped),
        Nil,
    ))
    .unwrap();
    assert!(dropped.get());
    assert_eq!(block_on(group), Nil);
}
