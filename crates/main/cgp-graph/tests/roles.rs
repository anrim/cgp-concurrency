//! Two roles share one provider but consume different inputs.
extern crate cgp_core as cgp;

use cgp::component::UseContext;
use cgp::prelude::*;
use cgp::types::{TypeOf, TypeProviderComponent};
use cgp_graph::{DagHandlers, Graph, cgp_index};
use cgp_handler::{Handler, HandlerComponent, ReturnInput};

struct Evaluate;
// This node can also run directly. Only UseContext should consult its binding.
type Prepare = ReturnInput;
struct Original;
struct Prepared;
struct Collect;

#[cgp_index]
type Roles = Product![Prepare, Original, Prepared, Collect];
type Edges = Product![
    (Prepare, Prepared),
    (Prepared, Collect),
    (Original, Collect)
];
type Compare = DagHandlers<Graph![Roles, Edges], UseContext>;
type Scores = Product![u32, u32];

#[cfg_attr(feature = "execution", derive(HasField))]
struct App<Strategy> {
    strategy: PhantomData<Strategy>,
    #[cfg(feature = "execution")]
    cancel: cgp_concurrency::runtime::CancellationToken,
    #[cfg(feature = "execution")]
    max_parallelism: core::num::NonZeroUsize,
}

impl<Strategy> HasErrorType for App<Strategy> {
    type Error = ();
}

#[cgp_impl(new Increment)]
#[use_type(HasErrorType.{Error = ()})]
impl Handler<Evaluate, u32> {
    type Output = u32;

    async fn handle(&self, _: PhantomData<Evaluate>, input: u32) -> Result<u32, ()> {
        Ok(input + 1)
    }
}

delegate_components! {
    <Strategy> App<Strategy> {
        TypeProviderComponent: UseType<bool>,
        Prepare: Strategy,
        [Original, Prepared]: Increment,
        Collect: ReturnInput,
        HandlerComponent: Compare,
    }
}

type Changed = App<Increment>;
type Unchanged = App<ReturnInput>;
type One = Graph![Product![Prepare], Product![]];
type Direct = DagHandlers<One>;
type Single = DagHandlers<One, UseContext>;
const _: PhantomData<Direct> = PhantomData::<DagHandlers<One, ()>>;

// The application's own type lookup uses the same key for unrelated data.
check_components! {
    #[check_trait(CheckTypes)]
    Changed { TypeProviderComponent: Prepare }
}
const _: PhantomData<bool> = PhantomData::<TypeOf<Changed, Prepare>>;

// Increment only takes u32. A direct node still accepts bool in this context.
const _: () = Direct::check::<Changed, Evaluate, bool, bool>();
const _: () = Single::check::<Changed, Evaluate, u32, u32>();
const _: () = Compare::check::<Changed, Evaluate, u32, Scores>();
const _: () = Compare::check::<Unchanged, Evaluate, u32, Scores>();

#[cfg(feature = "execution")]
mod execution {
    use cgp_concurrency::prelude::*;
    use cgp_handler::{CanHandle, ComputerComponent};
    use futures_lite::StreamExt;
    use futures_lite::future::block_on;

    use super::*;

    delegate_components! {
        <Strategy> App<Strategy> {
            AsyncExecutorComponent: InlineExecution,
        }
    }

    impl<Strategy> CanRaiseError<Cancelled> for App<Strategy> {
        fn raise_error(_: Cancelled) {}
    }

    check_components! {
        Changed { HandlerComponent: (Evaluate, u32) }
        Unchanged { HandlerComponent: (Evaluate, u32) }

        #[check_trait(CheckJobs)]
        #[check_providers(Direct, Single, Compare)]
        Changed { HandlerComponent: (Evaluate, u32) }

        #[check_trait(CheckStages)]
        #[check_providers(Direct, Single, Compare)]
        <'a> &'a Changed { ComputerComponent: (Evaluate, ()) }
    }

    fn app<Strategy>() -> App<Strategy> {
        App {
            strategy: PhantomData,
            cancel: CancellationToken::new(),
            max_parallelism: core::num::NonZeroUsize::MIN,
        }
    }

    #[test]
    fn swapping_one_binding_changes_only_its_dependent_result() {
        block_on(async {
            let tag = PhantomData::<Evaluate>;
            let changed = app::<Increment>();
            let unchanged = app::<ReturnInput>();
            assert_eq!(changed.handle(tag, 7).await, Ok(product![9, 8]));
            assert_eq!(unchanged.handle(tag, 7).await, Ok(product![8, 8]));
        });
    }

    #[test]
    fn only_use_context_overrides_the_node_handler() {
        let changed = app::<Increment>();
        let tag = PhantomData::<Evaluate>;
        assert_eq!(block_on(Direct::handle(&changed, tag, 7)), Ok(7));
        assert_eq!(block_on(Single::handle(&changed, tag, 7)), Ok(8));
    }

    #[test]
    fn shared_handlers_keep_separate_results_on_each_request() {
        block_on(async {
            let changed = app::<Increment>();
            let scores = Compare::stream(&changed, PhantomData::<Evaluate>, stream::iter([3, 5]))
                .collect::<Vec<_>>()
                .await;
            assert_eq!(scores, [Ok(product![5, 4]), Ok(product![7, 6])]);
        });
    }
}
